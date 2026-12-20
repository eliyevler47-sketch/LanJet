name: build-lanjet

on:
  push:
    branches: [ main ]
  workflow_dispatch:

jobs:
  android:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: subosito/flutter-action@v2
        with:
          channel: stable
      - name: Scaffold android
        run: |
          flutter create --org com.lanjet --project-name lanjet --platforms=android tmp_scaffold
          cp -r tmp_scaffold/android ./android
      - run: flutter pub get
      - name: Patch Android SDK and Manifest
        run: |
          python3 - <<'PY'
          import os, re, glob

          # 1) App build.gradle / build.gradle.kts -> compileSdk 36
          candidates = ['android/app/build.gradle', 'android/app/build.gradle.kts']
          app_gradle = next((p for p in candidates if os.path.exists(p)), None)
          if not app_gradle:
              raise SystemExit('app build.gradle(.kts) not found')
          s = open(app_gradle).read()
          s = re.sub(r'compileSdk\s*=\s*flutter\.compileSdkVersion', 'compileSdk = 36', s)
          s = re.sub(r'compileSdk\s*=\s*\d+', 'compileSdk = 36', s)
          s = re.sub(r'compileSdkVersion\s*=\s*flutter\.compileSdkVersion', 'compileSdkVersion = 36', s)
          s = re.sub(r'compileSdkVersion\s*=\s*\d+', 'compileSdkVersion = 36', s)
          s = re.sub(r'compileSdkVersion\s+flutter\.compileSdkVersion', 'compileSdkVersion 36', s)
          s = re.sub(r'compileSdkVersion\s+\d+', 'compileSdkVersion 36', s)
          open(app_gradle, 'w').write(s)

          # 2) Bütün plaginlərin öz build.gradle fayllarında compileSdk 36
          home = os.path.expanduser('~')
          patterns = [
              f'{home}/.pub-cache/hosted/pub.dev/*/android/build.gradle',
              f'{home}/.pub-cache/hosted/pub.dev/*/android/build.gradle.kts',
          ]
          for pat in patterns:
              for path in glob.glob(pat):
                  c = open(path).read()
                  c2 = re.sub(r'compileSdkVersion\s*(?:flutter\.)?\d+', 'compileSdkVersion 36', c)
                  c2 = re.sub(r'compileSdkVersion\s*flutter\.compileSdkVersion', 'compileSdkVersion 36', c2)
                  c2 = re.sub(r'compileSdk\s*=\s*flutter\.compileSdkVersion', 'compileSdk = 36', c2)
                  c2 = re.sub(r'compileSdk\s*=\s*\d+', 'compileSdk = 36', c2)
                  c2 = re.sub(r'compileSdk\s+\d+', 'compileSdk 36', c2)
                  if c2 != c:
                      open(path, 'w').write(c2)

          # 3) AndroidManifest icazələr və cleartext
          p = 'android/app/src/main/AndroidManifest.xml'
          s = open(p).read()
          perms = '''
              <uses-permission android:name="android.permission.INTERNET"/>
              <uses-permission android:name="android.permission.ACCESS_NETWORK_STATE"/>
              <uses-permission android:name="android.permission.ACCESS_WIFI_STATE"/>
              <uses-permission android:name="android.permission.CHANGE_WIFI_MULTICAST_STATE"/>
              <uses-permission android:name="android.permission.WAKE_LOCK"/>
              <uses-permission android:name="android.permission.FOREGROUND_SERVICE"/>
          '''
          if 'android.permission.INTERNET' not in s:
              s = s.replace('<application', perms + '\n    <application', 1)
          if 'usesCleartextTraffic' not in s:
              s = s.replace('<application', '<application android:usesCleartextTraffic="true"', 1)
          open(p, 'w').write(s)
          PY
      - run: flutter build apk --release
      - uses: actions/upload-artifact@v4
        with:
          name: lanjet-android-apk
          path: build/app/outputs/flutter-apk/app-release.apk

  windows:
    runs-on: windows-latest
    steps:
      - uses: actions/checkout@v4
      - uses: subosito/flutter-action@v2
        with:
          channel: stable
      - name: Scaffold windows
        run: |
          flutter create --org com.lanjet --project-name lanjet --platforms=windows tmp_scaffold
          Copy-Item -Recurse -Force tmp_scaffold\windows .\windows
      - run: flutter pub get
      - run: flutter build windows --release
      - uses: actions/upload-artifact@v4
        with:
          name: lanjet-windows-exe
          path: build/windows/x64/runner/Release/
