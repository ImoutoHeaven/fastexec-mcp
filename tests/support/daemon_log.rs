use std::fs::{File, read_dir};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

pub fn tail(runtime: &Path) -> String {
    const LIMIT: u64 = 4096;
    let namespaces = runtime.join("ns");
    let read_tail = || -> io::Result<String> {
        let mut entries = read_dir(&namespaces)?;
        let namespace = entries
            .next()
            .transpose()?
            .ok_or_else(|| io::Error::other("no fixture namespace"))?;
        if entries.next().is_some() {
            return Err(io::Error::other("multiple fixture namespaces"));
        }
        let path = namespace.path().join("daemon.log");
        let mut file = File::open(&path)?;
        let offset = file.metadata()?.len().saturating_sub(LIMIT);
        file.seek(SeekFrom::Start(offset))?;
        let mut bytes = Vec::new();
        file.take(LIMIT).read_to_end(&mut bytes)?;
        Ok(format!(
            "{}: {}",
            path.display(),
            String::from_utf8_lossy(&bytes)
        ))
    };
    read_tail()
        .unwrap_or_else(|error| format!("daemon log under {}: {error}", namespaces.display()))
}
