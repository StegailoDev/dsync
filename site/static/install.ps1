# Installs the dsync command on Windows.
#
#   irm https://dsync.stegailo.com/install.ps1 | iex
#
# Environment variables:
#   DSYNC_VERSION            the version to install, such as 0.1.0 (default: the latest)
#   DSYNC_INSTALL_DIR        where to put it (default: %LOCALAPPDATA%\Programs\dsync)
#   DSYNC_NO_MODIFY_PATH     set to 1 to leave PATH alone

& {
    $ErrorActionPreference = 'Stop'
    $ProgressPreference = 'SilentlyContinue'

    function Invoke-Task([string] $Label, [scriptblock] $Action) {
        try {
            $result = & $Action
        } catch {
            Write-Host "  $([char] 0x00D7) " -ForegroundColor Red -NoNewline
            Write-Host $Label
            throw
        }
        Write-Host "  $([char] 0x221A) " -ForegroundColor Green -NoNewline
        Write-Host $Label
        $result
    }

    function Get-File([string] $Url, [string] $Path) {
        try {
            Invoke-WebRequest -UseBasicParsing -Uri $Url -OutFile $Path
        } catch {
            throw "could not download ${Url}: $($_.Exception.Message)"
        }
    }

    # Appends a directory to the user's PATH. Goes through the registry, because
    # the usual .NET call would replace variables such as %USERPROFILE% in it.
    function Add-ToPath([string] $Dir, [string] $KeyName = 'Environment') {
        $key = [Microsoft.Win32.Registry]::CurrentUser.OpenSubKey($KeyName, $true)
        try {
            $old = [string] $key.GetValue('Path', '', 'DoNotExpandEnvironmentNames')
            $entries = @($old -split ';' | Where-Object { $_ })
            $expanded = $entries | ForEach-Object { [Environment]::ExpandEnvironmentVariables($_).TrimEnd('\') }
            if ($expanded -contains $Dir.TrimEnd('\')) { return $false }
            $key.SetValue('Path', (($entries + $Dir) -join ';'), 'ExpandString')
        } finally {
            $key.Close()
        }
        # Setting any variable this way tells running programs about the change.
        [Environment]::SetEnvironmentVariable('DSYNC_INSTALLER', $null, 'User')
        return $true
    }

    $work = $null
    $oldProtocol = [Net.ServicePointManager]::SecurityProtocol
    try {
        Write-Host ''
        Write-Host '  Welcome to the dsync installer!' -ForegroundColor Yellow
        Write-Host ''

        # Windows PowerShell 5.1 may not offer TLS 1.2 by itself.
        [Net.ServicePointManager]::SecurityProtocol = $oldProtocol -bor [Net.SecurityProtocolType]::Tls12

        # On ARM, Windows runs the x64 program.
        if (-not [Environment]::Is64BitOperatingSystem) { throw 'dsync needs a 64-bit Windows' }
        $target = 'x86_64-pc-windows-msvc'
        $base = if ($env:DSYNC_BASE_URL) { $env:DSYNC_BASE_URL } else { 'https://dsync.stegailo.com' }
        $dir = if ($env:DSYNC_INSTALL_DIR) { $env:DSYNC_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'Programs\dsync' }
        $dir = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($dir)

        $work = Join-Path ([IO.Path]::GetTempPath()) "dsync-install-$([Guid]::NewGuid())"
        New-Item -ItemType Directory -Path $work | Out-Null

        $version = $env:DSYNC_VERSION
        if (-not $version) {
            Invoke-Task 'Looking for the latest version' { Get-File "$base/dl/latest" "$work\latest" }
            $version = [IO.File]::ReadAllText("$work\latest").Trim()
        }
        $version = $version -replace '^v', ''
        if ($version -notmatch '^[0-9A-Za-z.+-]+$') { throw "`"$version`" is not a version" }

        $name = "dsync-$version-$target"
        $zip = "$work\$name.zip"
        $url = "$base/dl/v$version/$name.zip"

        Invoke-Task "Downloading dsync $version" {
            Get-File $url $zip
            Get-File "$url.sha256" "$zip.sha256"
        }
        Invoke-Task 'Checking its SHA-256' {
            $want = ([IO.File]::ReadAllText("$zip.sha256") -split '\s')[0]
            $got = (Get-FileHash -Algorithm SHA256 -LiteralPath $zip).Hash
            if ($want.Length -ne 64 -or $want -ne $got) {
                throw "the download is damaged: its SHA-256 is $got, not $want"
            }
        }
        Invoke-Task "Installing to $dir" {
            Expand-Archive -LiteralPath $zip -DestinationPath $work
            New-Item -ItemType Directory -Force -Path $dir | Out-Null
            try {
                Copy-Item -LiteralPath "$work\$name\dsync.exe" -Destination "$dir\dsync.exe" -Force
            } catch {
                throw "could not write $dir\dsync.exe; if dsync is running, stop it and try again: $($_.Exception.Message)"
            }
        }

        $added = $false
        if ($env:DSYNC_NO_MODIFY_PATH -ne '1') {
            $added = Invoke-Task 'Adding it to your PATH' { Add-ToPath $dir }
            if (($env:Path -split ';').TrimEnd('\') -notcontains $dir.TrimEnd('\')) { $env:Path += ";$dir" }
        }

        Write-Host ''
        Write-Host "  dsync $version is installed. " -ForegroundColor Green -NoNewline
        Write-Host 'Try: dsync --help'
        if ($added) { Write-Host '  Other open terminals see it after a restart.' }
        Write-Host ''
    } catch {
        # No "exit": that would close the window this was pasted into.
        Write-Host ''
        Write-Host "  Error: $($_.Exception.Message)" -ForegroundColor Red
        Write-Host '  dsync was not installed.'
        Write-Host ''
        $global:LASTEXITCODE = 1
    } finally {
        [Net.ServicePointManager]::SecurityProtocol = $oldProtocol
        if ($work) { Remove-Item -LiteralPath $work -Recurse -Force -ErrorAction SilentlyContinue }
    }
}
