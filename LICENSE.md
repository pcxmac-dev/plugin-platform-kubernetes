# Licence

What you may do with this repository's code, and what the parts of it that are not Liminal's ask of you.

## This repository's code

Everything in this repository that Liminal's authors wrote (its code, tests, test data and documents: all of it but
what the next section names) is under the BSD Zero Clause License (0BSD, SPDX `0BSD`). Its full text is in
[LICENSE](LICENSE). In short: you may use, copy, change and pass it on for any purpose, with or without a fee, with no
conditions at all, not even keeping a notice. It comes with no warranty of any kind.

The copyright holder may release future versions under a stricter licence. Every version already released stays under
0BSD for good: what you have under 0BSD, you keep under 0BSD. Contributions from outside are accepted only under 0BSD,
on terms that keep that freedom for the holder.

## Third-party parts in this repository

None. The files in `tests/data` are kubectl outputs in the shape kubectl prints them, written for the tests (names and
numbers only); they are Liminal's, under 0BSD.

The plugin names its icon (`kubernetes`, Kubernetes' helm); the drawing is in liminal-libs' `icons.js`, not here, and
liminal-libs' LICENSE.md says what applies to makers' marks drawn as icons (each maker's trademark rules: a mark names
the product and implies no endorsement).

## Dependencies (installed, not included)

What pip installs with this package. None of it is in this repository.

- **liminal-libs** (`>=1.97.0`, pcxmac-dev/liminal-libs): Liminal's own library, under 0BSD (decision D21). Its own
  dependencies and their licences are listed in its LICENSE.md.

For the tests only (the `dev` extra, never installed with the plugin): pytest (MIT). The CI workflow
(`.github/workflows/ci.yml`) runs on GitHub with GitHub's `actions/checkout` and `actions/setup-python` (both MIT):
build-time only, never shipped.

All of these are notice-only at most: whoever redistributes one of them keeps its licence and copyright notices with it.
None asks more than that.

## Software and services it drives

- **kubectl** (Apache-2.0, the Kubernetes project): this machine's (found on PATH: Docker Desktop's, winget's) or one
  inside Liminal's own WSL distributions, reached through `wsl.exe` (WSL: MIT). Installed by you; run with `-o json`.
- **The clusters kubectl reaches**: Kubernetes (Apache-2.0); a local one such as k3s (Apache-2.0) or kind (Apache-2.0);
  or Docker Desktop's Kubernetes, which comes under Docker Desktop's terms (the Docker Subscription Service Agreement,
  proprietary: free for personal use, education, non-commercial open source and businesses under 250 employees and $10
  million a year, a paid subscription otherwise).
- **The container images of the services it runs** for other plugins (a bare Pod for each part, pulled by digest by the
  cluster): each image is named, with its licence, by the plugin that asks for the service (for example
  plugin-platform-jenkins' recipe). Their contents carry their own licences, often with GPL parts in the
  operating-system layers; running them asks nothing of Liminal, passing an image on would.

None of this is in this repository or shipped by Liminal. You install each program (or the plugin installs it on your
click, from its maker's own servers) and you accept its licence or terms yourself. Liminal runs it as a separate program
and talks to it over its command line, its API or its files, so its licence places no condition on Liminal's code.
Conditions would apply only to whoever passes that software itself on to others, for example in an installer or a disk
image.

Liminal's master licence summary: https://github.com/pcxmac-dev/liminal/blob/main/LICENSES.md
