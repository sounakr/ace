#!/bin/bash

export STARROCKS_HOME=/workspaces/akashxdb
#rm -rf $STARROCKS_HOME/log $STARROCKS_HOME/meta $STARROCKS_HOME/storage
mkdir -p $STARROCKS_HOME/log $STARROCKS_HOME/meta

# Function to safely create a symbolic link
create_symlink() {
    local target="$1"
    local link_name="$2"
    
    if [ -L "$link_name" ]; then
        echo "Symbolic link $link_name already exists. Skipping."
    elif [ -e "$link_name" ]; then
        echo "Warning: $link_name exists but is not a symlink. Backing up and replacing."
        mv "$link_name" "${link_name}.bak"
        ln -s "$target" "$link_name"
    else
        mkdir -p "$(dirname "$link_name")"
        ln -s "$target" "$link_name"
    fi
}

# Create symbolic links for FE
create_symlink "$STARROCKS_HOME/bin" "$STARROCKS_HOME/fe/bin"
create_symlink "$STARROCKS_HOME/conf" "$STARROCKS_HOME/fe/conf"

# Create symbolic links for BE
create_symlink "$STARROCKS_HOME/bin" "$STARROCKS_HOME/be/output/bin"
create_symlink "$STARROCKS_HOME/conf" "$STARROCKS_HOME/be/output/conf"

#rm -rf $STARROCKS_HOME/fe/fe-core/target/lib/log4j-slf4j2-impl-2.23.1.jar

