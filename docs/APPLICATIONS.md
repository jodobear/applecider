# Applications using Applecider

| Project | What it uses Applecider for | What stays in the application |
|---|---|---|
| [Kili](https://github.com/jodobear/kili) | Verified queries, event drafts, publication outcomes | [nak](https://github.com/fiatjaf/nak) command compatibility, pipes, exit codes, scripted relay and scheduled jobs |
| [Pipsqueak](https://github.com/jodobear/pipsqueak) | Offline snapshots, live timelines, profiles and replies | Follow-list selection, terminal navigation, local storage policy and draft export |
| [Komori](https://github.com/jodobear/komori) | Signed event verification and controlled host reads | Build admission, browser containment and trusted UI |

Kakko is the planned Rust toolkit for napplet hosts. Build verification, grants and session lifetimes belong there. Komori remains the Linux application.

Each project pins Applecider independently. For a suspected SDK gap, compare the pinned and current behavior with [downstream replay](TESTING.md#downstream-replay). Follow [cross-project coordination](https://github.com/jodobear/applecider/blob/master/CONTRIBUTING.md#cross-project-coordination) when reporting a fix.
