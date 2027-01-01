#!/bin/bash
# Packs Hop with Python and Reticulum, so that it runs on a Mac that has neither:
#   package-macos.sh <Python with cryptography> <Reticulum source> <new folder>
# The folder holds the program `hop`, everything it needs, and the licenses.
set -euo pipefail
source=$(cd "$(dirname "$0")" && pwd); python=$1/bin/python3; reticulum=$(cd "$2" && pwd); out=$3
[ ! -e "$out" ] || { echo "$out exists already" >&2; exit 1; }
mkdir -p "$out"; out=$(cd "$out" && pwd); base=$out/files

read -r version stdlib program < <("$python" -Ic 'import os, sys, sysconfig
stdlib = os.path.realpath(sysconfig.__file__).rsplit("/sysconfig/", 1)[0]
version = "%d.%d" % sys.version_info[:2]
print(version, stdlib, os.path.join(stdlib, "../../bin/python" + version))')
lib=$base/lib/python$version; packages=$lib/site-packages
mkdir -p "$base/bin" "$packages" "$out/licenses"
cp -L "$program" "$base/bin/python3"
rsync -aL --exclude __pycache__ --exclude site-packages --exclude test --exclude tests \
  --exclude idlelib --exclude tkinter --exclude turtledemo --exclude turtle.py --exclude ensurepip \
  --exclude lib2to3 --exclude 'config-*' --exclude '_tkinter*' --exclude '_test*' \
  --exclude '_xxtest*' --exclude 'xxlimited*' --exclude '_ctypes_test*' --exclude '_sysconfig*data*' \
  --exclude '_sysconfig_vars*' --exclude build-details.json --exclude EXTERNALLY-MANAGED "$stdlib/" "$lib/"
for name in cryptography cffi _cffi_backend; do
  found=$("$python" -Ic "import $name; print($name.__file__)")
  case $found in */__init__.py) found=$(dirname "$found");; esac
  rsync -aL --exclude __pycache__ "$found" "$packages/"
done
rsync -aL --exclude __pycache__ "$reticulum/RNS" "$packages/"
rsync -a --exclude __pycache__ "$source/hop" "$packages/"
chmod -R u+w "$out"

# Libraries that macOS does not have move into the folder, and are found from there.
queue=("$base/bin/python3"); while IFS= read -r file; do queue+=("$file"); done < <(find "$lib" -name '*.so')
while [ ${#queue[@]} -gt 0 ]; do
  file=${queue[0]}; queue=("${queue[@]:1}"); changed=()
  up=$(dirname "${file#"$base"/}" | sed 's#[^/][^/]*#..#g')
  while IFS= read -r needed; do
    name=$(basename "$needed"); own=$base/lib/$name
    # The one of macOS needs no file beside it.
    case $name in libffi.*) changed+=(-change "$needed" /usr/lib/libffi.dylib); continue;; esac
    if [ ! -e "$own" ]; then cp -L "$needed" "$own"; chmod u+w "$own"; queue+=("$own"); fi
    changed+=(-change "$needed" "@loader_path/$up/lib/$name")
  done < <(otool -L "$file" | awk 'NR > 1 {print $1}' | grep -v '^/usr/lib/\|^/System/\|^@' | grep -vx "$(otool -D "$file" | tail -1)" || true)
  case $file in *.dylib) changed+=(-id "@loader_path/$(basename "$file")");; esac
  if [ ${#changed[@]} -gt 0 ]; then install_name_tool "${changed[@]}" "$file" 2>/dev/null; fi
  codesign --force --sign - "$file" 2>/dev/null
done

cat > "$out/hop" <<'RUN'
#!/bin/bash
# Hop, with the Python and the Reticulum beside it.
at=$0; while [ -L "$at" ]; do to=$(readlink "$at"); case $to in /*) at=$to;; *) at=$(dirname "$at")/$to;; esac; done
export CRYPTOGRAPHY_OPENSSL_NO_LEGACY=1
exec "$(cd "$(dirname "$at")" && pwd)/files/bin/python3" -I -B -m hop "$@"
RUN
chmod +x "$out/hop"

cp "$source/LICENSE" "$out/licenses/Hop.txt"
cp "$reticulum/LICENSE" "$out/licenses/Reticulum.txt"
cp "$lib/LICENSE.txt" "$out/licenses/Python.txt" 2>/dev/null || "$python" -Ic 'print(license.__class__ and __import__("site") and "".join(license._Printer__lines or []) or license)' > "$out/licenses/Python.txt"
for file in "$1"/lib/python"$version"/site-packages/cryptography-*/licenses/*; do
  cp -L "$file" "$out/licenses/cryptography-$(basename "$file")"
done

# Compiled files start faster. They name no folder of this Mac.
"$base/bin/python3" -I -B -m compileall -f -q --invalidation-mode unchecked-hash -s "$base" "$lib" || true
echo "$out: $(du -sh "$out" | cut -f1), macOS $(find "$base" -name '*.so' -o -name '*.dylib' -o -name python3 -type f | while read -r f; do otool -l "$f" | awk '/minos/{print $2; exit}'; done | sort -V | tail -1) or later"
left=$(find "$base" \( -name '*.so' -o -name '*.dylib' -o -name python3 \) -type f -exec otool -L {} + | grep -c '^	/nix\|^	/opt\|^	/Users' || true)
[ "$left" = 0 ] || { echo "$left libraries are still outside the folder" >&2; exit 1; }
