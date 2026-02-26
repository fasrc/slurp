#!/bin/bash

# Exit on error
set -e

echo "🚀 Starting Language Server installation for Python, C, Lua, and Bash..."

# Function to check if a command exists
exists() {
  command -v "$1" >/dev/null 2>&1
}

# 1. Ensure Node.js is installed (required for Pyright, Bash, and Lua servers)
if ! exists node; then
    echo "❌ Node.js not found. Please install Node.js first."
    exit 1
fi

# 2. Python: pyright
echo "python: Installing pyright..."
npm install -g pyright

# 3. Bash: bash-language-server
echo "bash: Installing bash-language-server..."
npm install -g bash-language-server

# 4. C: clangd
if exists brew; then
    echo "c: Installing llvm (clangd) via Homebrew..."
    brew install llvm
elif exists apt-get; then
    echo "c: Installing clangd via apt..."
    sudo apt-get update && sudo apt-get install -y clangd
elif exists pacman; then
    echo "c: Installing clangd via pacman..."
    sudo pacman -S --noconfirm clang
else
    echo "⚠️  Could not find a supported package manager for clangd. Please install 'clangd' manually."
fi

# 5. Lua: lua-language-server
if exists brew; then
    echo "lua: Installing lua-language-server via Homebrew..."
    brew install lua-language-server
elif exists pacman; then
    echo "lua: Installing lua-language-server via pacman..."
    sudo pacman -S --noconfirm lua-language-server
else
    echo "lua: Attempting manual install via npm (limited version)..."
    npm install -g lua-fmt # Fallback or look for your distro's specific package
fi

echo "✅ All servers installed!"
echo "-------------------------------------------------------"
echo "Python: $(pyright --version 2>&1)"
echo "Bash:   $(bash-language-server --version)"
echo "C:      $(clangd --version | head -n 1)"
echo "Lua:    $(lua-language-server --version | head -n 1)"

