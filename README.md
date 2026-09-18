# user-intelligence

The optional AI layer behind [ContentKit](https://github.com/open-rails/contentkit)'s
ports. ContentKit is deterministic and never links a provider; this library is
what a host adds when it wants semantic search, moderated comments, free-text
poll grouping or support assist.

Rebuilt from scratch on 2026-09-17 (design: `contentkit/DESIGN.md`). The former
support-agent library is discarded.
