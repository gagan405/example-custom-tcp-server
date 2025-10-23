use std::time::SystemTime;

pub fn timestamp() -> String {
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap();
    format!("[{}.{:03}]", now.as_secs(), now.subsec_millis())
}