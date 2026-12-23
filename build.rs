//! Build the private legacy console backend and optionally link Windows 7 thunks.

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

    assert_eq!(
        env::var("TARGET").as_deref(),
        Ok("x86_64-pc-windows-msvc"),
        "legacy-windows needs the x64 Windows MSVC target"
    );
    println!("cargo:rerun-if-changed=vendor/winpty/src");
    println!("cargo:rerun-if-changed=vendor/winpty/fastexec");
    let out = env::var("OUT_DIR").expect("Cargo output directory");
    let status = std::process::Command::new("cmd.exe")
        .args(["/d", "/c", r"vendor\winpty\fastexec\build.bat", &out])
        .status()
        .expect("start MSVC winpty build");
    assert!(status.success(), "winpty build failed with {status}");
    println!("cargo:rustc-link-search=native={out}");
    println!("cargo:rustc-link-lib=static=winpty");
    for lib in ["advapi32", "user32", "shell32"] {
        println!("cargo:rustc-link-lib={lib}");
    }
    println!("cargo:rustc-link-arg=/SUBSYSTEM:CONSOLE,6.01");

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
}
