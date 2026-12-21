//! Gives the shared library a name that programs linked to it can find it by.

fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    match std::env::var("CARGO_CFG_TARGET_OS").as_deref() {
        Ok("macos") => {
            println!("cargo::rustc-cdylib-link-arg=-Wl,-install_name,@rpath/libdsync_c.dylib")
        }
        Ok("linux") => println!("cargo::rustc-cdylib-link-arg=-Wl,-soname,libdsync_c.so"),
        _ => {}
    }
}
