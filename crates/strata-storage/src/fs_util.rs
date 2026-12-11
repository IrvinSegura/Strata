//! File-system helpers: owner-only permissions, symlink refusal and syncs, from
//! [`strata_fs`], which lets the simulation see what each sync makes durable.

pub(crate) use strata_fs::{create_dir, create_new_dir, open_file, sync_all, sync_data, sync_dir};
