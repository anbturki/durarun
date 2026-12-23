#!/bin/sh
# Writes THIRD_PARTY_LICENSES: the licence files of Go and of every module in the image's binary.
set -eu
cd "$(dirname "$0")/.."
out=THIRD_PARTY_LICENSES
: >"$out"

add() {
	printf '================ %s\n\n' "$1" >>"$out"
	cat "$2" >>"$out"
	printf '\n' >>"$out"
}

root="$(go env GOROOT)"
for file in "$root/LICENSE" "$root/../LICENSE"; do
	if [ -f "$file" ]; then
		add "Go standard library" "$file"
		break
	fi
done
modules="$(GOOS=linux CGO_ENABLED=0 go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' ./cmd/durarun | sort -u)"
echo "$modules" | while read -r path version dir; do
	found=
	for file in "$dir"/LICENSE* "$dir"/LICENCE* "$dir"/COPYING* "$dir"/NOTICE*; do
		if [ -f "$file" ]; then
			add "$path $version ($(basename "$file"))" "$file"
			found=1
		fi
	done
	if [ -z "$found" ]; then
		echo "no licence file: $path $version" >&2
		exit 1
	fi
done
