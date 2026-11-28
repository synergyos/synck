# Release summaries

Each release has `X.Y.Z.md` here: the opening of its GitHub Release, written for
people and agents. The release workflow refuses a tag without it. The notes are
this summary, then the version's `CHANGELOG.md` section under **Changes**, then
install notes.

Write it before tagging. Start with what the release is in two or three
sentences, then what breaks and what to do about it, then the few changes that
matter, then **For agents**: the exact facts an agent needs to act (formats read
and written, protocol, commands to start with). No top-level `#` heading; the
release title already names the version. Link with repository-relative paths;
the notes point them at the tagged commit.
