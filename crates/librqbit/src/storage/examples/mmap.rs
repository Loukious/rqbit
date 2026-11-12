use std::path::Path;

use anyhow::Context;
use memmap2::{MmapMut, MmapOptions};
use parking_lot::RwLock;

use crate::torrent_state::{ManagedTorrentShared, TorrentMetadata};

use crate::storage::{StorageFactory, StorageFactoryExt, TorrentStorage};

use crate::storage::filesystem::{FilesystemStorage, FilesystemStorageFactory};

#[derive(Default, Clone, Copy)]
pub struct MmapFilesystemStorageFactory {}

type OpenedMmap = RwLock<Option<MmapMut>>;

impl StorageFactory for MmapFilesystemStorageFactory {
    type Storage = MmapFilesystemStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        let fs_storage = FilesystemStorageFactory::default().create(shared, metadata)?;

        Ok(MmapFilesystemStorage {
            opened_mmaps: Vec::new(),
            file_lengths: Vec::new(),
            fs: fs_storage,
        })
    }

    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        self.boxed()
    }
}

pub struct MmapFilesystemStorage {
    opened_mmaps: Vec<OpenedMmap>,
    file_lengths: Vec<u64>,
    fs: FilesystemStorage,
}

impl MmapFilesystemStorage {
    fn map_file(&self, file_id: usize) -> anyhow::Result<Option<MmapMut>> {
        let file = self.fs.opened_files.get(file_id).context("no such file")?;
        let file = file.lock_read()?;
        if file.metadata()?.len() == 0 {
            return Ok(None);
        }
        unsafe { MmapOptions::new().map_mut(&*file) }
            .context("error mapping file")
            .map(Some)
    }

    fn ensure_mapped(&self, file_id: usize) -> anyhow::Result<()> {
        let mmap = self.opened_mmaps.get(file_id).context("no such file")?;
        if mmap.read().is_none() {
            let mut mmap = mmap.write();
            if mmap.is_none() {
                self.fs
                    .ensure_file_length(file_id, self.file_lengths[file_id])?;
                *mmap = self.map_file(file_id)?;
            }
        }
        Ok(())
    }
}

impl TorrentStorage for MmapFilesystemStorage {
    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.ensure_mapped(file_id)?;
        if buf.is_empty() {
            return Ok(());
        }
        let g = self
            .opened_mmaps
            .get(file_id)
            .context("no such file")?
            .read();
        let start = offset;
        let end = offset + buf.len() as u64;
        let start = start.try_into()?;
        let end = end.try_into()?;
        buf.copy_from_slice(
            g.as_ref()
                .context("cannot read an empty file")?
                .get(start..end)
                .context("read outside mapped file")?,
        );
        Ok(())
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.ensure_mapped(file_id)?;
        if buf.is_empty() {
            return Ok(());
        }
        let mut g = self
            .opened_mmaps
            .get(file_id)
            .context("no such file")?
            .write();
        let start = offset;
        let end = offset + buf.len() as u64;
        let start = start.try_into()?;
        let end = end.try_into()?;
        g.as_mut()
            .context("cannot write an empty file")?
            .get_mut(start..end)
            .context("write outside mapped file")?
            .copy_from_slice(buf);
        Ok(())
    }

    fn file_exists(&self, file_id: usize) -> bool {
        self.fs.file_exists(file_id)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        self.fs.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        self.fs.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, len: u64) -> anyhow::Result<()> {
        let mut mmap = self
            .opened_mmaps
            .get(file_id)
            .context("no such file")?
            .write();
        if mmap.as_ref().is_some_and(|mmap| mmap.len() as u64 == len) {
            return Ok(());
        }
        // Windows cannot resize a file while its mapping is alive. Hold the map
        // lock across unmapping, resizing and remapping so readers cannot race it.
        *mmap = None;
        self.fs.ensure_file_length(file_id, len)?;
        *mmap = self.map_file(file_id)?;
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Self {
            opened_mmaps: self
                .opened_mmaps
                .iter()
                .map(|m| RwLock::new(m.write().take()))
                .collect(),
            file_lengths: self.file_lengths.clone(),
            fs: self.fs.take_fs()?,
        }))
    }

    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
        only_files: Option<&[usize]>,
    ) -> anyhow::Result<()> {
        self.fs.init(shared, metadata, only_files)?;
        self.file_lengths = metadata.file_infos.iter().map(|file| file.len).collect();
        let mut mmaps = Vec::new();
        for (idx, file) in self.fs.opened_files.iter().enumerate() {
            let Ok(fg) = file.lock_write() else {
                mmaps.push(RwLock::new(None));
                continue;
            };
            fg.set_len(metadata.file_infos[idx].len)
                .context("mmap storage: error setting length")?;
            let mmap = if metadata.file_infos[idx].len == 0 {
                None
            } else {
                Some(unsafe { MmapOptions::new().map_mut(&*fg) }.context("error mapping file")?)
            };
            mmaps.push(RwLock::new(mmap));
        }

        self.opened_mmaps = mmaps;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use bencode::{BencodeValueOwned as Value, bencode_serialize_to_writer};
    use buffers::ByteBufOwned;
    use librqbit_core::constants::CHUNK_SIZE;
    use sha1w::{ISha1, ISha256, Sha1, Sha256};
    use tempfile::TempDir;

    use super::*;
    use crate::{AddTorrent, AddTorrentOptions, ManagedTorrentState, Session, SessionOptions};

    fn dict(entries: impl IntoIterator<Item = (ByteBufOwned, Value)>) -> Value {
        Value::Dict(entries.into_iter().collect::<HashMap<_, _>>())
    }

    // Each aligned file is exactly one BEP 52 piece, so its pieces root is the
    // SHA-256 parent of two block hashes and no separate piece layer is needed.
    fn hybrid_torrent(content: &[u8]) -> Vec<u8> {
        let mut sha1 = Sha1::new();
        sha1.update(content);
        let piece_hash = sha1.finish();
        let mut sha256 = Sha256::new();
        for block in content.as_chunks::<{ CHUNK_SIZE as usize }>().0 {
            let mut block_hash = Sha256::new();
            block_hash.update(block);
            sha256.update(&block_hash.finish());
        }
        let root = sha256.finish();
        let mut files = Vec::new();
        let mut file_tree = Vec::new();
        for filename in [b"first.bin".as_slice(), b"second.bin".as_slice()] {
            files.push(dict([
                (
                    b"length".as_slice().into(),
                    Value::Integer(content.len() as i64),
                ),
                (
                    b"path".as_slice().into(),
                    Value::List(vec![Value::Bytes(filename.into())]),
                ),
            ]));
            file_tree.push((
                filename.into(),
                dict([(
                    b"".as_slice().into(),
                    dict([
                        (
                            b"length".as_slice().into(),
                            Value::Integer(content.len() as i64),
                        ),
                        (
                            b"pieces root".as_slice().into(),
                            Value::Bytes(root.as_slice().into()),
                        ),
                    ]),
                )]),
            ));
        }
        let info = dict([
            (b"file tree".as_slice().into(), dict(file_tree)),
            (b"files".as_slice().into(), Value::List(files)),
            (b"meta version".as_slice().into(), Value::Integer(2)),
            (
                b"name".as_slice().into(),
                Value::Bytes(b"mmap-test".as_slice().into()),
            ),
            (
                b"piece length".as_slice().into(),
                Value::Integer(content.len() as i64),
            ),
            (
                b"pieces".as_slice().into(),
                Value::Bytes([piece_hash, piece_hash].concat().into()),
            ),
        ]);
        let mut encoded = Vec::new();
        bencode_serialize_to_writer(dict([(b"info".as_slice().into(), info)]), &mut encoded)
            .unwrap();
        encoded
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn selecting_unmapped_file_maps_disk_and_can_resize_it() -> anyhow::Result<()> {
        let dir = TempDir::with_prefix("rqbit_mmap_selection")?;
        let content = vec![0x5a; CHUNK_SIZE as usize * 2];
        let session = Session::new_with_opts(
            dir.path().to_owned(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                default_storage_factory: Some(MmapFilesystemStorageFactory {}.boxed()),
                ..Default::default()
            },
        )
        .await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(hybrid_torrent(&content)),
                Some(AddTorrentOptions {
                    paused: true,
                    only_files: Some(vec![0]),
                    output_folder: Some(dir.path().to_string_lossy().into_owned()),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .expect("torrent handle");
        handle.wait_until_initialized().await?;
        assert!(dir.path().join("first.bin").exists());
        assert!(!dir.path().join("second.bin").exists());
        session
            .update_only_files(&handle, &HashSet::from([1]))
            .await?;
        handle.with_state(|state| -> anyhow::Result<()> {
            let ManagedTorrentState::Paused(paused) = state else {
                anyhow::bail!("expected paused fixture");
            };
            assert!(!paused.files.file_exists(1));
            paused.files.pwrite_all(1, 0, &content)?;
            assert!(paused.files.file_exists(1));
            assert_eq!(std::fs::read(dir.path().join("second.bin"))?, content);
            let mut read = vec![0; content.len()];
            paused.files.pread_exact(1, 0, &mut read)?;
            assert_eq!(read, content);
            paused
                .files
                .ensure_file_length(1, content.len() as u64 + 16)?;
            paused
                .files
                .pwrite_all(1, content.len() as u64, b"new mapped bytes")?;
            let mut tail = [0; 16];
            paused
                .files
                .pread_exact(1, content.len() as u64, &mut tail)?;
            assert_eq!(&tail, b"new mapped bytes");
            assert_eq!(
                &std::fs::read(dir.path().join("second.bin"))?[content.len()..],
                b"new mapped bytes",
            );
            let transferred = paused.files.take()?;
            transferred.pread_exact(1, content.len() as u64, &mut tail)?;
            assert_eq!(&tail, b"new mapped bytes");
            Ok(())
        })?;
        session.stop().await;
        Ok(())
    }
}
