//! Optional Windows 7 thunking hook for `legacy-windows` builds.

use std::env;
use std::path::Path;

fn main() {
    if env::var_os("CARGO_FEATURE_LEGACY_WINDOWS").is_none() {
        return;
    }
    if env::var("CARGO_CFG_TARGET_OS").as_deref() != Ok("windows") {
        return;
    }

    println!("cargo:rerun-if-env-changed=FASTEXEC_YY_THUNKS_OBJ");

    let Some(obj) = env::var_os("FASTEXEC_YY_THUNKS_OBJ").filter(|value| !value.is_empty()) else {
        return;
    };

    let path = Path::new(&obj);
    let Ok(meta) = std::fs::metadata(path) else {
        panic!("FASTEXEC_YY_THUNKS_OBJ does not exist: {}", path.display());
    };
    if !meta.is_file() {
        panic!(
            "FASTEXEC_YY_THUNKS_OBJ is not a regular file: {}",
            path.display()
        );
    }

    let obj_str = path.to_str().unwrap_or_else(|| {
        panic!(
            "FASTEXEC_YY_THUNKS_OBJ path is not valid UTF-8: {}",
            path.display()
        )
    });

    println!("cargo:rerun-if-changed={obj_str}");
    println!("cargo:rustc-link-arg={obj_str}");
    if env::var("CARGO_CFG_TARGET_ENV").as_deref() == Ok("msvc") {
        // YY_Thunks_for_Win7.obj leaves `CoTaskMemAlloc` unresolved (`U __imp_CoTaskMemAlloc`) and
        // embeds `/DEFAULTLIB:"Ole32.lib"`. Newer Windows 10/11 SDK `Ole32.lib` resolves
        // `CoTaskMemAlloc` to Win8+ `combase.dll`, which does not exist on Windows 7. Passing a
        // minimal import library for `ole32.dll` via `/WHOLEARCHIVE:` forces `link.exe` to load
        // its single short import member before searching normal `.lib` archives
        // (`windows.0.52.0.lib` / `/DEFAULTLIB:"Ole32.lib"`), so `__imp_CoTaskMemAlloc` resolves
        // to `ole32.dll` rather than `combase.dll`.
        if env::var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("x86_64") {
            let out_dir = Path::new(
                &env::var_os("OUT_DIR").expect("OUT_DIR is set by Cargo for build scripts"),
            )
            .to_path_buf();
            let compat_lib = out_dir.join("ole32_win7_compat.lib");
            std::fs::write(&compat_lib, build_ole32_win7_compat_lib())
                .unwrap_or_else(|err| panic!("failed to write {}: {err}", compat_lib.display()));
            let compat_str = compat_lib.to_str().unwrap_or_else(|| {
                panic!("OUT_DIR path is not valid UTF-8: {}", compat_lib.display())
            });
            println!("cargo:rustc-link-arg=/WHOLEARCHIVE:{compat_str}");
        }
        println!("cargo:rustc-link-arg=/SUBSYSTEM:CONSOLE,6.01");
    }
}

/// Builds a minimal x86_64 COFF short import library exporting `CoTaskMemAlloc` from `ole32.dll`.
fn build_ole32_win7_compat_lib() -> Vec<u8> {
    const IMAGE_FILE_MACHINE_AMD64: u16 = 0x8664;
    const IMPORT_CODE_NAME_FLAGS: u16 = 0x0004; // Type = IMPORT_CODE (0), NameType = IMPORT_NAME (1) << 2
    const SYMBOL: &[u8] = b"CoTaskMemAlloc\0";
    const IMP_SYMBOL: &[u8] = b"__imp_CoTaskMemAlloc\0";
    const DLL: &[u8] = b"ole32.dll\0";

    // Lexical ASCII order: 'C' (0x43) < '_' (0x5F).
    let mut string_table = Vec::with_capacity(SYMBOL.len() + IMP_SYMBOL.len());
    string_table.extend_from_slice(SYMBOL);
    string_table.extend_from_slice(IMP_SYMBOL);

    let first_body_len = 4 + 4 * 2 + string_table.len();
    let second_body_len = 4 + 4 + 4 + 2 * 2 + string_table.len();
    let first_padded_len = first_body_len + (first_body_len & 1);
    let second_padded_len = second_body_len + (second_body_len & 1);
    let import_member_offset =
        u32::try_from(8 + (60 + first_padded_len) + (60 + second_padded_len))
            .expect("archive offset fits in u32");

    let mut first_body = Vec::with_capacity(first_body_len);
    first_body.extend_from_slice(&2u32.to_be_bytes());
    first_body.extend_from_slice(&import_member_offset.to_be_bytes());
    first_body.extend_from_slice(&import_member_offset.to_be_bytes());
    first_body.extend_from_slice(&string_table);

    let mut second_body = Vec::with_capacity(second_body_len);
    second_body.extend_from_slice(&1u32.to_le_bytes()); // Number of members
    second_body.extend_from_slice(&import_member_offset.to_le_bytes()); // Member offsets
    second_body.extend_from_slice(&2u32.to_le_bytes()); // Number of symbols
    second_body.extend_from_slice(&1u16.to_le_bytes()); // 1-based member index for CoTaskMemAlloc
    second_body.extend_from_slice(&1u16.to_le_bytes()); // 1-based member index for __imp_CoTaskMemAlloc
    second_body.extend_from_slice(&string_table);

    let mut import_data = Vec::with_capacity(SYMBOL.len() + DLL.len());
    import_data.extend_from_slice(SYMBOL);
    import_data.extend_from_slice(DLL);
    let data_len = u32::try_from(import_data.len()).expect("import data length fits in u32");

    let mut import_body = Vec::with_capacity(20 + import_data.len());
    import_body.extend_from_slice(&0x0000u16.to_le_bytes()); // Sig1
    import_body.extend_from_slice(&0xFFFFu16.to_le_bytes()); // Sig2
    import_body.extend_from_slice(&0u16.to_le_bytes()); // Version
    import_body.extend_from_slice(&IMAGE_FILE_MACHINE_AMD64.to_le_bytes());
    import_body.extend_from_slice(&0u32.to_le_bytes()); // TimeDateStamp
    import_body.extend_from_slice(&data_len.to_le_bytes()); // SizeOfData
    import_body.extend_from_slice(&0u16.to_le_bytes()); // Ordinal/Hint
    import_body.extend_from_slice(&IMPORT_CODE_NAME_FLAGS.to_le_bytes());
    import_body.extend_from_slice(&import_data);

    let mut lib = Vec::with_capacity(import_member_offset as usize + 60 + import_body.len() + 1);
    lib.extend_from_slice(b"!<arch>\n");
    push_ar_member(&mut lib, "/", &first_body);
    push_ar_member(&mut lib, "/", &second_body);
    push_ar_member(&mut lib, "ole32.dll/", &import_body);
    lib
}

fn push_ar_member(out: &mut Vec<u8>, name: &str, body: &[u8]) {
    use std::io::Write;
    let header_start = out.len();
    writeln!(
        out,
        "{name:<16}{:<12}{:<6}{:<6}{:<8}{:<10}`",
        "0",
        "0",
        "0",
        "0",
        body.len()
    )
    .expect("writing archive header to Vec cannot fail");
    debug_assert_eq!(out.len() - header_start, 60);
    out.extend_from_slice(body);
    if !body.len().is_multiple_of(2) {
        out.push(b'\n');
    }
}
