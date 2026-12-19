# Getting up to speed for new threads

Reading README.md should usually suffice to get yourself started.

# Rust Development Guidelines

- Prefer idiomatic, straightforward Rust.
- Follow the existing project architecture and conventions.
- Prefer minimal dependencies.
- Use the standard library where practical.
- Avoid unnecessary abstractions, macros and generic complexity.
- Handle errors explicitly; avoid unwrap() and expect() in production code unless justified.
- Respect ownership and borrowing rather than introducing unnecessary cloning.
- Prefer composition over complicated trait hierarchies.
- Keep functions small and responsibilities clear.
- Write tests for new functionality and regression tests for bug fixes.
- Run cargo fmt, cargo check and relevant tests after changes.
- Run cargo clippy and address meaningful warnings.
- Do not suppress compiler or Clippy warnings without justification.
- Explain architectural decisions before introducing substantial complexity.
- Do not modify unrelated code.
