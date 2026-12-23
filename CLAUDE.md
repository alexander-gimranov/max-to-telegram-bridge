# Repository rules

## Update the deployed bridge

WinRunner runs the bridge from `C:\W\win-runner\deploy\bin\max-bridge\max-bridge.exe`, with `C:\W\max-tg` as the working directory. To update it, run these PowerShell commands from the repository root, in order. Don't start the next command until the previous one succeeds.

1. Build the English release. The build stops if `LANGUAGE` isn't set.

   ```powershell
   $env:LANGUAGE = "en"; cargo build -p max-bridge --release
   ```

2. Stop the bridge:

   ```powershell
   C:\W\win-runner\deploy\winrunnerctl.exe stop bridge
   ```

3. Copy the new executable:

   ```powershell
   Copy-Item C:\W\max-tg\target\release\max-bridge.exe C:\W\win-runner\deploy\bin\max-bridge\max-bridge.exe -Force
   ```

   If the file is in use, the bridge is still stopping. Wait a few seconds, and then run the command again.

4. Start the bridge:

   ```powershell
   C:\W\win-runner\deploy\winrunnerctl.exe start bridge
   ```

`winrunnerctl` works only while WinRunner is running. Don't stop or start the `max-bridge` process any other way, because WinRunner manages it.
