---
name: fork-update
description: Update this personal Zed fork to the latest upstream stable release by rebasing its patches. Use when the owner types /fork-update or asks to update the fork to a new Zed version.
---

# Update the fork

Goal: branch `personal` = the latest stable Zed tag plus the owner's patches, one commit per topic, built and tested.
`upstream` is zed-industries/zed, `origin` is the fork.

Rebase, never merge: stable tags sit on separate release branches, and `git log <tag>..personal` must stay the full
list of the owner's changes.

## Limits

- Until the owner approves at the end: do not move `personal`, push, or change files in the main checkout (the
  worktree that has `personal` checked out). Fetching, the old-state tag and a worktree are fine.
- Ask before installing or upgrading any tool. Never install the app or touch the running Zed.
- Uncommitted changes and untracked files in the main checkout are normal. Leave them alone, never commit or stash
  them, and list them in the report.
- Never commit the README review banner that AGENTS.md requires, or anything from `tasks/`.

## Steps

1. **Versions.** `git fetch upstream --tags`. It exits with an error because moving tags (`nightly`, `collab-*`) are
   rejected; that is harmless as long as the version tags arrive. Do not force it.
   - Target: the highest `vX.Y.Z` tag without `-pre`.
   - Base: `git describe --tags --abbrev=0 --match 'v*' --exclude '*-pre' personal`.
   - Base equals target: say "already up to date" with the version and stop.
   - `personal` differs from `origin/personal`: ask which one counts.
2. **Toolchain.** Compare `rust-toolchain.toml` at the target with `rustup toolchain list` before any cargo command in
   the new tree: rustup would install a missing toolchain without asking. Missing: stop and ask.
3. **Old state.** Tag `personal` as `personal-<base>`. Name taken by another commit: add a suffix, never move a tag.
4. **Worktree.** Work on branch `fork-update` in a worktree outside the main checkout, starting at `personal`. Reuse an
   existing one only if it holds nothing but the README banner and its commits are all in `personal`; otherwise ask.
   Add the README banner there, uncommitted.
5. **Rebase.** `git -c merge.conflictstyle=zdiff3 rebase --autostash --onto <target> <base> fork-update`. In a conflict,
   keep the upstream change and the intent of the patch.
6. **Overlap.** For each patch, read what upstream changed between base and target in the same area, also where git
   merged cleanly. Drop a patch only when upstream clearly covers it. Partly or unclear: keep it and report it.
7. **Nothing lost.** `git range-diff <base>..personal <target>..fork-update`; explain every difference.
8. **Checks**, for all crates the patches touch (`git diff --name-only <target> fork-update -- crates`):
   - `cargo build --locked -p zed -p cli`, `./script/clippy -p ...`, `cargo test --locked --no-fail-fast -p ...`.
   - The WebRTC download of `webrtc-sys` times out in a fresh `target/`. If its version in `Cargo.lock` is unchanged,
     copy a `webrtc-sys/*/out/webrtc-*/mac-arm64-release` folder from the main checkout's `target/` and export
     `LK_CUSTOM_WEBRTC=<copy>` for every cargo command.
   - Put each fix into the patch it belongs to (`git commit --fixup`, then
     `GIT_SEQUENCE_EDITOR=: git rebase -i --autosquash --autostash <target>`), not into a commit on top. Check again what the fix affects.
     A fixup whose context holds lines a later patch adds conflicts in the squash: keep the earlier patch's side, then
     check that `git diff <head before the squash> fork-update` is empty. Run `cargo fmt` only on the files you fixed.
   - A failing test: run it on the plain target tag. It fails there too: report it as upstream's, do not fix it.
   - `script/fork-test`: each test the patches add must exist and pass (its list is in the script; a patch that adds,
     renames or drops a test updates it). Then `script/fork-test --e2e-only` if Docker is running, otherwise report it
     as not run: a dev build of Zed and its CLI against a Linux ssh host in Docker, with a stand-in agent. It never
     touches the installed Zed; a Zed window opens while it runs. A failure keeps the run folder and the container.
9. **This skill.** If a step was wrong or a new trap cost time, correct this file in the patch that contains it.

## Report, then ask

Report: old and new version; each patch as unchanged, adapted or dropped, with the reason; conflicts and how they were
resolved; issues found; checks with results, and what was not checked; upstream changes that matter for the owner's use
(agent threads, the CLI, remote projects, settings that changed meaning).

Then ask for one approval for both:

- Move `personal`: in the main checkout, check that `personal` is still at the old-state tag, then
  `git reset --keep fork-update`. It keeps uncommitted changes and refuses if the update touches the same file. If it
  refuses, stop and ask; never use `--hard`. Compare `git status` and `git diff` before and after.
- Push: `git push --force-with-lease=personal:<old commit> origin personal <old-state tag>`.

Afterwards say that `script/fork-bundle` builds the DMG and that the owner installs it by hand.
