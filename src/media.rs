//! Bounded media container/brand detection, RFC 8089 file URIs, and opt-in image scaling.

mod compress;
mod detect;
mod uri;

#[cfg(test)]
pub(crate) mod tests;

pub use compress::{CompressFailure, compress_image, encode_base64, is_compressible_image};
pub use detect::{
    DetectedMedia, MediaKind, SNIFF, detect_file, detect_inline, detect_path, extension_for_mime,
};
pub use uri::file_uri;
