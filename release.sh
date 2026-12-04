#!/usr/bin/env bash
# 构建并发布 GitHub Release（默认读 Cargo.toml 版本，tag = vX.Y.Z）
# 用法：./release.sh [--draft] [--skip-build]
# 需要：干净工作区、origin/main 与本地一致、GitHub 凭据（credential manager 或 GITHUB_TOKEN）
# 可选：COMR_PROXY=http://127.0.0.1:7897（git 与 curl 都走该代理）、DRY_RUN=1（只打包不发布）
set -euo pipefail
cd "$(dirname "$0")"

REPO_SLUG="Axinyp/ComR"
API="https://api.github.com/repos/$REPO_SLUG"
DRAFT=false
SKIP_BUILD=false
for arg in "$@"; do
  case "$arg" in
    --draft) DRAFT=true ;;
    --skip-build) SKIP_BUILD=true ;;
    -h|--help) sed -n '2,7p' "$0"; exit 0 ;;
    *) echo "未知参数：$arg" >&2; exit 2 ;;
  esac
done

GIT=(git)
CURL=(curl -fsSL)
if [ -n "${COMR_PROXY:-}" ]; then
  GIT=(git -c "http.proxy=$COMR_PROXY" -c "https.proxy=$COMR_PROXY")
  CURL=(curl -fsSL -x "$COMR_PROXY")
fi

VERSION=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
[ -n "$VERSION" ] || { echo "读不到 Cargo.toml 的 version" >&2; exit 1; }
TAG="v$VERSION"
ASSET="comr-$TAG-win-x64.zip"
echo "==> $REPO_SLUG $TAG"

if [ -n "$(${GIT[@]} status --porcelain)" ]; then
  echo "工作区不干净，先提交再发版" >&2
  exit 1
fi
${GIT[@]} fetch -q origin main --tags
LOCAL=$(${GIT[@]} rev-parse HEAD)
REMOTE=$(${GIT[@]} rev-parse origin/main)
if [ "$LOCAL" != "$REMOTE" ]; then
  echo "本地 main ($LOCAL) 与 origin/main ($REMOTE) 不一致，先推送" >&2
  exit 1
fi

if ! $SKIP_BUILD; then
  export PATH="$HOME/.cargo/bin:$PATH"
  echo "==> 构建"
  cargo build --release
fi
EXE="${CARGO_TARGET_DIR:-target}/release/comr.exe"
[ -f "$EXE" ] || { echo "找不到 $EXE" >&2; exit 1; }

echo "==> 打包 $ASSET"
WORK=$(mktemp -d)
mkdir -p "$WORK/comr-rel"
cp "$EXE" README.md "$WORK/comr-rel/"
WIN_REL=$(cygpath -w "$WORK/comr-rel")
WIN_ZIP=$(cygpath -w "$WORK/$ASSET")
powershell -NoProfile -Command "Compress-Archive -Path '$WIN_REL\*' -DestinationPath '$WIN_ZIP' -Force"
mkdir -p dist
mv "$WORK/$ASSET" "dist/$ASSET"
rm -rf "$WORK"
echo "    dist/$ASSET  $(du -h "dist/$ASSET" | cut -f1)"

NOTES=$(git log --pretty='- %s' "$(git describe --tags --abbrev=0 2>/dev/null || git rev-list --max-parents=0 HEAD)"..HEAD 2>/dev/null | head -20)
[ -n "$NOTES" ] || NOTES="- 首次发布"

if [ "${DRY_RUN:-0}" = "1" ]; then
  echo "==> DRY_RUN：跳过发布。即将创建 $TAG（draft=$DRAFT），上传 dist/$ASSET"
  printf '%s\n' "$NOTES"
  exit 0
fi

TOKEN="${GITHUB_TOKEN:-}"
if [ -z "$TOKEN" ]; then
  TOKEN=$(printf "protocol=https\nhost=github.com\n\n" | git credential fill 2>/dev/null | sed -n 's/^password=//p' || true)
fi
[ -n "$TOKEN" ] || { echo "没有 GitHub 凭据：设置 GITHUB_TOKEN 或让 credential manager 存一份" >&2; exit 1; }
AUTH="Authorization: Bearer $TOKEN"

PAYLOAD=$(mktemp)
node -e '
const [tag, notes, draft] = process.argv.slice(1);
console.log(JSON.stringify({
  tag_name: tag,
  name: tag,
  draft: draft === "true",
  prerelease: false,
  body: `## comr ${tag}\n\nWindows x64 单文件 exe。\n\n### 变更\n${notes}\n\n### 运行环境\n- Windows x64，需 VC++ 2015-2022 运行库（\`VCRUNTIME140.dll\`）\n- 桥接需 com0com（仓库 \`tools/com0com/\`），首次创建端口对需管理员权限\n- 局域网明文 TCP + 口令鉴权，勿暴露公网\n\n详细说明见 [docs/使用手册.md](https://github.com/'$REPO_SLUG'/blob/main/docs/使用手册.md)。`
}));
' "$TAG" "$NOTES" "$DRAFT" > "$PAYLOAD"

echo "==> 创建 release $TAG"
HTTP=$(${CURL[@]} -o dist/.release.json -w '%{http_code}' -X POST \
  -H "$AUTH" -H 'Accept: application/vnd.github+json' \
  "$API/releases" -d @"$PAYLOAD" || true)
rm -f "$PAYLOAD"
if [ "$HTTP" = "422" ]; then
  echo "release $TAG 已存在（版本号没改？）" >&2
  exit 1
fi
[ "$HTTP" = "201" ] || { echo "创建失败 HTTP $HTTP"; head -c 300 dist/.release.json; echo; exit 1; }
URL=$(node -e 'console.log(require("./dist/.release.json").html_url)')
UPLOAD=$(node -e 'console.log(require("./dist/.release.json").upload_url.replace(/\{.*\}/,""))')
RELEASE_ID=$(node -e 'console.log(require("./dist/.release.json").id)')

# 同名附件先删掉，方便重跑
OLD=$(${CURL[@]} -H "$AUTH" "$API/releases/$RELEASE_ID/assets" | node -e 'let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{const a=JSON.parse(s).find(x=>x.name===process.argv[1]);if(a)console.log(a.id)})' "$ASSET")
if [ -n "$OLD" ]; then
  ${CURL[@]} -X DELETE -H "$AUTH" "$API/releases/assets/$OLD" > /dev/null
fi

echo "==> 上传 $ASSET"
${CURL[@]} -X POST -H "$AUTH" -H 'Content-Type: application/zip' \
  --data-binary @"dist/$ASSET" "$UPLOAD?name=$ASSET" > /dev/null
rm -f dist/.release.json
echo "==> 完成：$URL"
