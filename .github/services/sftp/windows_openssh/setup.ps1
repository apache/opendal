# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Starts the OpenSSH server of Windows on 127.0.0.1:2222 with the key in
# $HOME/sftp-ci/authorized_keys.

$ErrorActionPreference = 'Stop'
# Fail when a native command such as ssh-keygen fails.
$PSNativeCommandUseErrorActionPreference = $true
$SftpDir = (Join-Path $env:USERPROFILE 'sftp-ci').Replace('\', '/')

if (-not (Get-Service sshd -ErrorAction SilentlyContinue)) {
  Add-WindowsCapability -Online -Name OpenSSH.Server~~~~0.0.1.0
}
Stop-Service sshd -ErrorAction SilentlyContinue
# Create the host keys of the sshd service. Git also ships ssh-keygen.
& "$env:WINDIR\System32\OpenSSH\ssh-keygen.exe" -A

# The default sshd_config gives administrators, which include the runner
# user, a shared key file. Replace it to use AuthorizedKeysFile.
@"
Port 2222
ListenAddress 127.0.0.1
AuthorizedKeysFile $SftpDir/authorized_keys
PasswordAuthentication no
KbdInteractiveAuthentication no
StrictModes no
Subsystem sftp "C:/Windows/System32/OpenSSH/sftp-server.exe"
"@ | Set-Content -Path "$env:ProgramData\ssh\sshd_config" -Encoding ascii
icacls "$SftpDir/authorized_keys" /inheritance:r /grant:r "$($env:USERNAME):(F)" /grant:r "SYSTEM:(F)" /grant:r "Administrators:(F)"
Start-Service sshd

$Listening = $false
for ($i = 0; $i -lt 30 -and -not $Listening; $i++) {
  $Listening = (Test-NetConnection 127.0.0.1 -Port 2222 -WarningAction SilentlyContinue).TcpTestSucceeded
  if (-not $Listening) { Start-Sleep -Seconds 1 }
}
if (-not $Listening) { throw 'sshd is not listening on port 2222' }
