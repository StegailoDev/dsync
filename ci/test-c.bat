@echo off
rem Compiles and runs the C example against an unpacked C library.
rem   ci\test-c.bat dist\libdsync-VERSION-TARGET
setlocal
set "PKG=%~f1"
set "VSWHERE=%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe"
for /f "usebackq delims=" %%i in (`"%VSWHERE%" -latest -products * -property installationPath`) do set "VS=%%i"
set "PATH=%PATH%;%ProgramFiles(x86)%\Microsoft Visual Studio\Installer"
call "%VS%\VC\Auxiliary\Build\vcvars64.bat" >nul || exit /b 1

set "WORK=%TEMP%\dsync-c-%RANDOM%"
mkdir "%WORK%\src\sub" || exit /b 1
echo one>"%WORK%\src\a"
echo two>"%WORK%\src\sub\b"
cd /d "%WORK%"

cl /nologo /W4 /WX /I"%PKG%\include" "%PKG%\sync.c" /Feshared.exe "%PKG%\lib\dsync_c.lib" || exit /b 1
copy /y "%PKG%\lib\dsync_c.dll" . >nul
cl /nologo /W4 /WX /MT /I"%PKG%\include" "%PKG%\sync.c" /Festatic.exe "%PKG%\lib\dsync_c_static.lib" ws2_32.lib ntdll.lib bcrypt.lib advapi32.lib userenv.lib || exit /b 1

for %%k in (shared static) do (
    .\%%k.exe src/ %%k-dst || exit /b 1
    fc /b src\a %%k-dst\a >nul || exit /b 1
    fc /b src\sub\b %%k-dst\sub\b >nul || exit /b 1
    .\%%k.exe missing none && exit /b 1
)
cd /d "%TEMP%"
rmdir /s /q "%WORK%"
echo C library works
exit /b 0
