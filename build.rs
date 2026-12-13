use std::env;
use std::path::PathBuf;

fn main() {
    println!("cargo:rerun-if-changed=Info.plist");

    let target = env::var("TARGET").expect("Cargo provides TARGET to build scripts");
    if target == "aarch64-apple-darwin" {
        let manifest_dir = PathBuf::from(
            env::var_os("CARGO_MANIFEST_DIR").expect("Cargo provides CARGO_MANIFEST_DIR"),
        );
        let info_plist = manifest_dir.join("Info.plist");
        assert!(
            info_plist.is_file(),
            "{} is required for the macOS binary's privacy usage descriptions",
            info_plist.display()
        );
        println!(
            "cargo:rustc-link-arg-bin=bt-whistle-scribe=-Wl,-sectcreate,__TEXT,__info_plist,{}",
            info_plist.display()
        );
    }
}
