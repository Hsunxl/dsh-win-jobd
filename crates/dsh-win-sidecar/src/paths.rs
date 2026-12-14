//! Path normalization, `cwd_norm` prefix isolation and pipe-name derivation.
//!
//! Contract §6: an `uncertain` job quarantines its `cwd_norm`, and `start_job` is rejected with
//! `ERR_CWD_QUARANTINED` while any live quarantine shares a prefix with the requested cwd.
//!
//! `cwd_norm` is a *comparison* form, not a display form: separators become `\`, the string is
//! lowercased (Windows path comparisons are case-insensitive), `.` segments are dropped, `..`
//! segments are folded, and the trailing separator is removed except for a drive or UNC root.

use std::path::PathBuf;

use crate::hexcodec::to_hex_lower;

/// Normalize a working directory into the `cwd_norm` comparison form.
///
/// The function is lexical on purpose: `start_job` verifies existence separately, and a
/// lexical form stays stable for a path whose tree has just been torn down (a quarantine must
/// outlive the processes it fences off).
pub fn normalize_cwd(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let mut text = trimmed.replace('/', "\\");
    for prefix in ["\\\\?\\", "\\??\\"] {
        if let Some(rest) = text.strip_prefix(prefix) {
            text = rest.to_string();
            break;
        }
    }
    if text.starts_with("\\\\") {
        // UNC: `\\server\share\tail`.
        let body = text.trim_start_matches('\\');
        let mut segments: Vec<String> = Vec::new();
        for segment in body.split('\\') {
            fold_segment(&mut segments, segment);
        }
        return format!("\\\\{}", segments.join("\\")).to_lowercase();
    }
    let (root, body) = split_root(&text);
    let mut segments: Vec<String> = Vec::new();
    for segment in body.split('\\') {
        fold_segment(&mut segments, segment);
    }
    let mut out = root;
    out.push_str(&segments.join("\\"));
    out.to_lowercase()
}

/// Split `c:\rest` / `\rest` / `rest` into its root prefix and the remainder.
fn split_root(text: &str) -> (String, &str) {
    let bytes = text.as_bytes();
    if bytes.len() >= 2 && bytes[1] == b':' && bytes[0].is_ascii_alphabetic() {
        (format!(r"{}\", &text[..2]), &text[2..])
    } else if let Some(rest) = text.strip_prefix('\\') {
        ("\\".to_string(), rest)
    } else {
        (String::new(), text)
    }
}

/// Fold one path segment into `segments`, never walking above the root.
fn fold_segment(segments: &mut Vec<String>, segment: &str) {
    match segment {
        "" | "." => {}
        ".." => {
            segments.pop();
        }
        other => segments.push(other.to_string()),
    }
}

/// True when `prefix` is `path` or an ancestor directory of it, on a separator boundary.
///
/// `c:\work` is a prefix of `c:\work\job1` but not of `c:\workshop`.
pub fn is_path_prefix(prefix: &str, path: &str) -> bool {
    if prefix.is_empty() {
        return true;
    }
    if prefix == path {
        return true;
    }
    if !path.starts_with(prefix) {
        return false;
    }
    if prefix.ends_with('\\') {
        return true;
    }
    path.as_bytes().get(prefix.len()) == Some(&b'\\')
}

/// True when the two normalized paths overlap: same directory, or one contains the other.
/// This is the quarantine predicate of contract §6.
pub fn paths_overlap(left: &str, right: &str) -> bool {
    is_path_prefix(left, right) || is_path_prefix(right, left)
}

/// First eight hex characters of a FNV-1a 64-bit hash; stable across builds and platforms.
pub fn fnv1a_hash8(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    to_hex_lower(&hash.to_be_bytes())[..8].to_string()
}

/// Current user SID string, or a stable placeholder when the token query is unavailable.
pub fn user_sid() -> String {
    match win_ffi::token::current_user_sid_string() {
        Ok(sid) if !sid.is_empty() => sid,
        _ => "sid-unavailable".to_string(),
    }
}

/// Profile key: `DSH_SIDECAR_PROFILE` when set, otherwise the user SID.
pub fn profile_key() -> String {
    match std::env::var(crate::PROFILE_ENV) {
        Ok(value) if !value.trim().is_empty() => format!("profile:{}", value.trim()),
        _ => format!("sid:{}", user_sid()),
    }
}

/// Stable 8-hex profile hash used in the pipe name and the default state directory.
pub fn profile_hash8() -> String {
    fnv1a_hash8(&profile_key())
}

/// Stable 8-hex owner hash used in the pipe name.
pub fn owner_hash8() -> String {
    fnv1a_hash8(&format!("owner:{}", user_sid()))
}

/// `\\.\pipe\dsh-win-sidecar-v1-<owner>-<profile>`; `DSH_SIDECAR_PIPE` overrides it.
pub fn resolve_pipe_name() -> String {
    if let Ok(override_name) = std::env::var(crate::PIPE_ENV_OVERRIDE) {
        if !override_name.trim().is_empty() {
            return pipe_path(override_name.trim());
        }
    }
    pipe_name(&owner_hash8(), &profile_hash8())
}

/// Build the canonical pipe path for an owner/profile pair.
pub fn pipe_name(owner_hash: &str, profile_hash: &str) -> String {
    format!("\\\\.\\pipe\\dsh-win-sidecar-v1-{owner_hash}-{profile_hash}")
}

/// Prefix a bare pipe name with `\\.\pipe\` when needed, leaving a full path untouched.
pub fn pipe_path(name: &str) -> String {
    if name.starts_with("\\\\") {
        name.to_string()
    } else {
        format!("\\\\.\\pipe\\{name}")
    }
}

/// Default state directory: `%LOCALAPPDATA%\dsh-win-sidecar\<profile-hash8>`.
pub fn default_state_dir() -> Option<PathBuf> {
    let local = std::env::var_os("LOCALAPPDATA")?;
    Some(PathBuf::from(local).join("dsh-win-sidecar").join(profile_hash8()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_folds_separators_case_and_dot_segments() {
        assert_eq!(normalize_cwd("C:/Work/Job1/"), "c:\\work\\job1");
        assert_eq!(normalize_cwd("c:\\Work\\.\\Job1"), "c:\\work\\job1");
        assert_eq!(normalize_cwd("C:\\Work\\a\\..\\B"), "c:\\work\\b");
        assert_eq!(normalize_cwd("C:\\"), "c:\\");
        assert_eq!(normalize_cwd("\\\\?\\C:\\Work"), "c:\\work");
        assert_eq!(normalize_cwd(""), "");
        assert_eq!(normalize_cwd("  C:\\Work\\  "), "c:\\work");
    }

    #[test]
    fn normalize_is_idempotent() {
        let once = normalize_cwd("C:\\Work\\Job\\");
        assert_eq!(normalize_cwd(&once), once);
    }

    #[test]
    fn prefix_is_boundary_aware() {
        assert!(is_path_prefix("c:\\work", "c:\\work\\job1"));
        assert!(!is_path_prefix("c:\\work", "c:\\workshop"));
        assert!(is_path_prefix("c:\\", "c:\\anything"));
        assert!(is_path_prefix("c:\\work", "c:\\work"));
        assert!(!is_path_prefix("c:\\work", "d:\\work"));
    }

    #[test]
    fn overlap_is_symmetric_and_container_aware() {
        assert!(paths_overlap("c:\\work", "c:\\work\\job1"));
        assert!(paths_overlap("c:\\work\\job1", "c:\\work"));
        assert!(!paths_overlap("c:\\work", "c:\\workshop"));
        assert!(!paths_overlap("c:\\a", "d:\\a"));
    }

    #[test]
    fn hash_is_stable_and_eight_hex_chars() {
        assert_eq!(fnv1a_hash8("abc").len(), 8);
        assert_eq!(fnv1a_hash8("abc"), fnv1a_hash8("abc"));
        assert_ne!(fnv1a_hash8("abc"), fnv1a_hash8("abd"));
        assert_eq!(fnv1a_hash8(""), "cbf29ce4");
    }

    #[test]
    fn pipe_names_are_fully_qualified() {
        let name = pipe_name("deadbeef", "00112233");
        assert_eq!(name, "\\\\.\\pipe\\dsh-win-sidecar-v1-deadbeef-00112233");
        assert_eq!(pipe_path("dsh-win-sidecar-v1-x"), "\\\\.\\pipe\\dsh-win-sidecar-v1-x");
        assert_eq!(pipe_path(name.as_str()), name);
    }
}
