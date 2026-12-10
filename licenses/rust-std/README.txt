The Rust standard library links crates.io crates (addr2line, object,
miniz_oxide, adler2) and compiler_builtins' bundled libm (musl, CORE-MATH),
which the toolchain's COPYRIGHT-library.html, shipped as
LICENSE.rust-standard-library.html, does not list. THIRD-PARTY-LICENSES.txt
reproduces their licenses.

source.json records the toolchain they were taken from. generate.sh fails when
`rustc -V` differs: on a toolchain bump, read library/Cargo.lock at the new
rustc commit, find the linked crates.io packages that COPYRIGHT-library.html
does not cover, and update all three files.
