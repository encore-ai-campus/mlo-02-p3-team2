#!/bin/bash
# 안드로이드 설치 파일(APK)을 만든다. 쓰임: npm run apk  (결과: ~/sign-app/dist/KSLBoard.apk)
# 필요한 것: JDK 21, Android SDK(~/Library/Android/sdk). android 폴더가 없으면 먼저 npx expo prebuild --platform android
set -e
cd "$(dirname "$0")/.."
# JDK는 21로 고정한다 (더 새 JDK로는 Gradle이 실패한다). 다른 자리에 있으면 KSL_JAVA_HOME으로 알려 준다
export JAVA_HOME="${KSL_JAVA_HOME:-/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home}"
export ANDROID_HOME="${ANDROID_HOME:-$HOME/Library/Android/sdk}"
# 앱 안에 넣는 페이지와 좌표 모델 (tools/build_engine.mjs가 offline 폴더에 만들어 둔다)
ASSETS=android/app/src/main/assets/ksl
mkdir -p "$ASSETS"
cp offline/index.html offline/vision_wasm_internal.js offline/vision_wasm_internal.wasm offline/hand_landmarker.task offline/pose_landmarker_lite.task "$ASSETS/"
echo "sdk.dir=$ANDROID_HOME" > android/local.properties
LOG=android/build/ksl-build.log
mkdir -p android/build
if ! (cd android && ./gradlew assembleRelease -PreactNativeArchitectures=arm64-v8a --console=plain) > "$LOG" 2>&1; then
  echo "빌드 실패. 끝부분:"; tail -25 "$LOG"; exit 1
fi
grep -E "^BUILD" "$LOG"
mkdir -p "$HOME/sign-app/dist"
cp android/app/build/outputs/apk/release/app-release.apk "$HOME/sign-app/dist/KSLBoard.apk"
ls -la "$HOME/sign-app/dist/KSLBoard.apk" | awk '{print "APK", $5, "바이트"}'
