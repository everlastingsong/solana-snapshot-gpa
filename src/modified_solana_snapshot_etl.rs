// This file contains code from the solana-snapshot-etl project
// Source: https://github.com/riptl/solana-snapshot-etl/blob/d1f569b3e9384ba54948d59875da08dfbec4559e/src/archived.rs
// Source: https://github.com/riptl/solana-snapshot-etl/blob/d1f569b3e9384ba54948d59875da08dfbec4559e/src/lib.rs

use solana_snapshot_etl::{
    solana::{deserialize_from, AccountsDbFields, DeserializableVersionedBank, SerializableAccountStorageEntry},
    append_vec::AppendVec, Result, SnapshotError,
};
use log::info;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Component, Path};
use std::pin::Pin;
use std::time::Instant;
use tar::{Archive, Entries, Entry};
use std::ffi::OsStr;
use std::str::FromStr;

fn parse_append_vec_name(name: &OsStr) -> Option<(u64, u64)> {
    let name = name.to_str()?;
    let mut parts = name.splitn(2, '.');
    let slot = u64::from_str(parts.next().unwrap_or(""));
    let id = u64::from_str(parts.next().unwrap_or(""));
    match (slot, id) {
        (Ok(slot), Ok(version)) => Some((slot, version)),
        _ => None,
    }
}

pub type AppendVecIterator<'a> = Box<dyn Iterator<Item = Result<(u64, u64, AppendVec)>> + 'a>;

pub trait SnapshotExtractor: Sized {
    fn iter(&mut self) -> AppendVecIterator<'_>;
}

/// Extracts account data from a .tar.zst stream.
pub struct ArchiveSnapshotExtractor<Source>
where
    Source: Read + Unpin + 'static,
{
    accounts_db_fields: AccountsDbFields<SerializableAccountStorageEntry>,
    _archive: Pin<Box<Archive<zstd::Decoder<'static, BufReader<Source>>>>>,
    entries: Option<Entries<'static, zstd::Decoder<'static, BufReader<Source>>>>,
}

impl<Source> SnapshotExtractor for ArchiveSnapshotExtractor<Source>
where
    Source: Read + Unpin + 'static,
{
    fn iter(&mut self) -> AppendVecIterator<'_> {
        Box::new(self.unboxed_iter())
    }
}

impl<Source> ArchiveSnapshotExtractor<Source>
where
    Source: Read + Unpin + 'static,
{
    pub fn from_reader(source: Source) -> Result<Self> {
        let tar_stream = zstd::stream::read::Decoder::new(source)?;
        let mut archive = Box::pin(Archive::new(tar_stream));

        // This is safe as long as we guarantee that entries never gets accessed past drop.
        let archive_static = unsafe { &mut *((&mut *archive) as *mut Archive<_>) };
        let mut entries = archive_static.entries()?;

        // Search for snapshot manifest.
        let mut snapshot_file: Option<Entry<_>> = None;
        for entry in entries.by_ref() {
            let entry = entry?;
            let path = entry.path()?;
            if Self::is_snapshot_manifest_file(&path) {
                snapshot_file = Some(entry);
                break;
            } else if parse_append_vec_path(&path).is_some() {
                // TODO Support archives where AppendVecs precede snapshot manifests
                return Err(SnapshotError::UnexpectedAppendVec);
            }
        }
        let snapshot_file = snapshot_file.ok_or(SnapshotError::NoSnapshotManifest)?;
        //let snapshot_file_len = snapshot_file.size();
        let snapshot_file_path = snapshot_file.path()?.as_ref().to_path_buf();

        info!("Opening snapshot manifest: {:?}", &snapshot_file_path);
        let mut snapshot_file = BufReader::new(snapshot_file);

        let pre_unpack = Instant::now();
        let versioned_bank: DeserializableVersionedBank = deserialize_from(&mut snapshot_file)?;
        drop(versioned_bank);
        let versioned_bank_post_time = Instant::now();

        let accounts_db_fields: AccountsDbFields<SerializableAccountStorageEntry> =
            deserialize_from(&mut snapshot_file)?;
        let accounts_db_fields_post_time = Instant::now();
        drop(snapshot_file);

        info!(
            "Read bank fields in {:?}",
            versioned_bank_post_time - pre_unpack
        );
        info!(
            "Read accounts DB fields in {:?}",
            accounts_db_fields_post_time - versioned_bank_post_time
        );

        Ok(ArchiveSnapshotExtractor {
            _archive: archive,
            accounts_db_fields,
            entries: Some(entries),
        })
    }

    fn unboxed_iter(&mut self) -> impl Iterator<Item = Result<(u64, u64, AppendVec)>> + '_ {
        self.entries
            .take()
            .into_iter()
            .flatten()
            .filter_map(|entry| {
                let mut entry = match entry {
                    Ok(x) => x,
                    Err(e) => return Some(Err(e.into())),
                };
                let path = match entry.path() {
                    Ok(x) => x,
                    Err(e) => return Some(Err(e.into())),
                };
                let (slot, id) = parse_append_vec_path(&path)?;
                Some(self.process_entry(&mut entry, slot, id))
            })
    }

    fn process_entry(
        &self,
        entry: &mut Entry<'static, zstd::Decoder<'static, BufReader<Source>>>,
        slot: u64,
        id: u64,
    ) -> Result<(u64, u64, AppendVec)> {
        let current_len = append_vec_len(&self.accounts_db_fields.0, slot, id, entry.size())?;
        let append_vec = AppendVec::new_from_reader(entry, current_len)?;
        Ok((slot, id, append_vec))
    }

    fn is_snapshot_manifest_file(path: &Path) -> bool {
        let mut components = path.components();
        if components.next() != Some(Component::Normal("snapshots".as_ref())) {
            return false;
        }
        let slot_number_str_1 = match components.next() {
            Some(Component::Normal(slot)) => slot,
            _ => return false,
        };
        // Check if slot number file is valid u64.
        if slot_number_str_1
            .to_str()
            .and_then(|s| s.parse::<u64>().ok())
            .is_none()
        {
            return false;
        }
        let slot_number_str_2 = match components.next() {
            Some(Component::Normal(slot)) => slot,
            _ => return false,
        };
        components.next().is_none() && slot_number_str_1 == slot_number_str_2
    }
}

fn parse_append_vec_path(path: &Path) -> Option<(u64, u64)> {
    let mut components = path.strip_prefix("accounts").ok()?.components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(name)), None) => parse_append_vec_name(name),
        _ => None,
    }
}

impl ArchiveSnapshotExtractor<File> {
    pub fn open(path: &Path) -> Result<Self> {
        Self::from_reader(File::open(path)?)
    }
}

fn append_vec_len(
    storages: &std::collections::HashMap<u64, Vec<SerializableAccountStorageEntry>>,
    slot: u64,
    id: u64,
    file_size: u64,
) -> Result<usize> {
    // Agave 4.4+ writes an empty storage map and archives only the used bytes.
    if storages.is_empty() {
        return usize::try_from(file_size).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "AppendVec too large").into()
        });
    }

    storages
        .get(&slot)
        .and_then(|entries| entries.iter().find(|entry| entry.id as u64 == id))
        .map(|entry| entry.accounts_current_len)
        .ok_or(SnapshotError::UnexpectedAppendVec)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_accepts_append_vec_paths_under_accounts() {
        assert_eq!(parse_append_vec_path(Path::new("accounts/42.7")), Some((42, 7)));
        assert_eq!(parse_append_vec_path(Path::new("snapshots/42.7")), None);
        assert_eq!(parse_append_vec_path(Path::new("accounts/sub/42.7")), None);
    }

    #[test]
    fn empty_storage_map_uses_tar_size() {
        assert_eq!(append_vec_len(&Default::default(), 42, 7, 512).unwrap(), 512);
    }

    #[test]
    fn populated_storage_map_requires_matching_slot_and_id() {
        let entry = SerializableAccountStorageEntry {
            id: 7,
            accounts_current_len: 200,
        };
        let storages = std::collections::HashMap::from([(42, vec![entry])]);
        assert_eq!(append_vec_len(&storages, 42, 7, 512).unwrap(), 200);
        for (slot, id) in [(41, 7), (42, 8)] {
            assert!(matches!(
                append_vec_len(&storages, slot, id, 512),
                Err(SnapshotError::UnexpectedAppendVec)
            ));
        }
    }
}
