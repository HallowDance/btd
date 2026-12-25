# AUR packages

Each directory here is the full contents of one AUR package repository.
The PKGBUILD and `.SRCINFO` must change together; CI fails if they drift.
After editing a PKGBUILD, regenerate it:

```sh
makepkg --printsrcinfo > .SRCINFO
```

## Releasing

Pushing a `v*` tag makes `release.yml` open a PR that bumps `pkgver` and
`sha256sums` in `btd-bluetooth-bin`. Merge it, then push the package to the
AUR:

```sh
git clone ssh://aur@aur.archlinux.org/btd-bluetooth-bin.git /tmp/aur-bin
cp contrib/arch/btd-bluetooth-bin/{PKGBUILD,.SRCINFO} /tmp/aur-bin/
git -C /tmp/aur-bin commit -am "Update to $version"
git -C /tmp/aur-bin push
```

`btd-bluetooth-git` computes its version at build time, so it only needs a
push when its PKGBUILD changes.
