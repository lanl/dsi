import os
import csv
import tarfile
import subprocess
import tempfile
import uuid
import yaml
import time
import shutil
import pandas as pd
from pathlib import Path, PurePosixPath
from typing import Iterator
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import redirect_stdout, contextmanager
from collections import OrderedDict
from urllib.parse import urlparse
import posixpath
import shlex

from dsi.core import Terminal
from dsi.utils.federated.federate_datasets import federate_datasets, pull_data

class Sync:
    """
    A class defined to assist in data management activities for DSI

    Sync is where data movement functions such as copy (to remote location) and
    sync (local filesystem with remote) exist.
    """
    def __init__(self, project_name, isVerbose = False, no_parent = False, skip_index = False, **kwargs):
        if "../" in project_name:
            raise ValueError("Error: Please use absolute paths instead of relative")
        self.project_name = project_name.replace("\\", "/")
        self.verbose = isVerbose
        self.no_parent = no_parent
        self.skip_index = skip_index
        self.add_dbs = kwargs.pop("add_dbs", [])

        extension = ""
        for ext in (".duckdb", ".sqlite", ".db", ".sqlite3"):
            if project_name.lower().endswith(ext):
                self.project_name = project_name[:-len(ext)]
                extension = ext
                break
        if extension != "":
            self.full_db_name = self.project_name + extension
            if not os.path.exists(self.full_db_name):
                print("Creating new database: " + self.full_db_name)
                # We now allow a user to begin indexing from an empty database, so bypass raise
                #raise ValueError(f"Database {self.full_db_name} not found. Please input an existing database name.")

        else:
            proj_db_found = False
            for ext in (".db", ".duckdb", ".sqlite", ".sqlite3"):
                if os.path.exists(self.project_name + ext):
                    if proj_db_found:
                        raise ValueError(f"Multiple databases found with {project_name}. Specify an extension.")
                    self.full_db_name = self.project_name + ext
                    proj_db_found = True

            if not proj_db_found:
                raise ValueError(f"No database found with name {project_name}. Please input an existing database name.")
        
        self.remote_location = None
        self.local_location = None

        self.t = Terminal()
        # First check if user can create db here
        if "/" in project_name:
            create_bool = self.t.can_create_file_here(project_name.rsplit("/", 1)[0])
        else:
            create_bool = self.t.can_create_file_here()
        if create_bool is False:
            raise RuntimeError(f"Cannot open the {project_name} database due to write permissions. Please try elsewhere.")
    
        self.backend_name = self.t.identify_backend(self.full_db_name)
        # Allows an empty database to be created, autoselect SQLite for the user
        if self.backend_name is None:
            #raise ValueError("Unsupported DSI database type. Currently supporting: Sqlite, DuckDB")
            print("Auto-selecting sqlite backend.")
            self.backend_name = "Sqlite"

        with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
            self.t.load_backend(self.backend_name, filename=self.full_db_name)

        # Actually create a database and add a placeholder table
        if not self.t.valid_backend(self.t.loaded_backend):
            #raise RuntimeError(f"{project_name} database must have metadata in it before trying to call DSI move functions.")
            with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                self.t.load_reader("Dictionary", collection={'location_type': ""}, table_name="federation")
                self.t.ingest()
                self.t.active_metadata = OrderedDict()


    def _overwrite(self, names, dfs):
        self.t.dsi_tables.remove("filesystem")
        try:
            self.t.overwrite_table(names, dfs)
        finally:
            self.t.dsi_tables.append("filesystem")


    def index(self, local_loc, remote_loc):
        """
        Helper function to gather filesystem information, local and remote locations
        to create a filesystem entry in a new or existing database
        """
        if not (Path(local_loc).is_absolute() and Path(local_loc).exists() and Path(local_loc).is_dir()):
            raise ValueError("Input local path must be an absolute path to an existing directory.")
        if "../" in remote_loc or "..\\" in remote_loc:
            raise ValueError("Please use an absolute remote path, not relative.")

        local_loc = local_loc.replace("\\", "/") # convert to posix path for local location
        local_loc = local_loc if local_loc.endswith("/") else local_loc + "/"
        remote_loc = remote_loc.replace("\\", "/") # convert to posix path for remote location
        remote_loc = remote_loc if remote_loc.endswith("/") else remote_loc + "/"

        if self.verbose:
            print("loc: " + local_loc + " rem: " + remote_loc)

        self.edited_files = {}
        self.unique_dirs = set()

        curr_fs_table = pd.DataFrame()
        table_list = self.t.list(True)
        if "federated" in table_list and "filesystem" in table_list:
            filesystem_df = self.t.get_table("filesystem")
            fed_table = self.t.get_table("federated")
            fed_local, fed_remote = fed_table.iloc[0].tolist()
            new_remote = posixpath.join(remote_loc, self.project_name) + "/"
            same_remote = fed_remote in (new_remote, new_remote.split(":", 1)[-1])
            # only skip reindexing if data not moved yet
            if "file_abs" in filesystem_df.columns.tolist():
                if fed_local == local_loc:
                    self.remote_location = new_remote
                    self.local_location = local_loc
                    if same_remote:
                        if self.verbose:
                            print("DSI Index complete!\n")
                        return

                    # update remote file paths to use new remote location
                    filesystem_df["file_remote"] = filesystem_df["file_remote"].str.replace(fed_remote, self.remote_location, regex=False)
                    
                    # update remote location in federated table
                    fed_table.at[fed_table.index[0], "remote_location"] = self.remote_location

                    self._overwrite(["federated", "filesystem"], [fed_table, filesystem_df])

                    if self.verbose:
                        print("DSI Index complete!\n")
                    return
            else:
                if self.skip_index:
                    # adding fake file_abs col so it goes through actual skip dircrawl check above
                    filesystem_df["file_abs"] = None
                    self._overwrite("filesystem", filesystem_df)
                    return self.index(local_loc, remote_loc)
                else:
                    if fed_local == local_loc and same_remote:
                        curr_fs_table = filesystem_df


        # Data Crawl and gather metadata of local location
        file_list = [(f.replace("\\", "/"), st) for f, st in self.dircrawl2(local_loc, self.verbose)]
        file_len = len(file_list)
        if self.verbose:
            print(f"Crawled {file_len} files.")

        self.remote_location = posixpath.join(remote_loc, self.project_name) + "/"
        self.local_location = local_loc

        # Create ordered dictionary
        st_dict = OrderedDict()
        st_dict['file_origin'] = []
        st_dict['file_abs'] = [] # Temporary column for unix copy
        st_dict['size']= []
        st_dict['modified_time'] = []
        st_dict['created_time'] = []
        st_dict['accessed_time'] = []
        st_dict['mode'] = []
        st_dict['inode'] = []
        st_dict['device'] = []
        st_dict['n_links'] = []
        st_dict['uid'] = []
        st_dict['gid'] = []
        st_dict['uuid'] = []
        st_dict['file_remote'] = []

        if self.verbose:
            print("Collection object [", end="")
            last = -10

        prev_mtime = dict(zip(curr_fs_table["file_origin"], curr_fs_table["modified_time"])) if not curr_fs_table.empty else None
        folder_name = Path(local_loc).name
        for i, (file, st) in enumerate(file_list, 1):
            rel_file = file[len(local_loc):]
            parent_rel_file = f"{folder_name}/{rel_file}"
            # append future location to st_dict
            if self.no_parent: # exclude parent dir of every file in remote location
                rfilepath = posixpath.join(remote_loc, self.project_name, rel_file)
            else:
                rfilepath = posixpath.join(remote_loc, self.project_name, parent_rel_file)
            st_dict['file_origin'].append(rel_file)
            st_dict['file_abs'].append(file) # Temporary column for unix copy
            st_dict['size'].append(st.st_size)
            st_dict['modified_time'].append(st.st_mtime)
            st_dict['created_time'].append(st.st_ctime)
            st_dict['accessed_time'].append(st.st_atime)
            st_dict['mode'].append(st.st_mode)
            st_dict['inode'].append(st.st_ino)
            st_dict['device'].append(st.st_dev)
            st_dict['n_links'].append(st.st_nlink)
            st_dict['uid'].append(st.st_uid)
            st_dict['gid'].append(st.st_gid)
            st_dict['uuid'].append(self.gen_uuid(st))
            st_dict['file_remote'].append(rfilepath.replace("\\", "/"))

            if prev_mtime is not None:
                if prev_mtime.get(rel_file) != st.st_mtime:
                    remote_rel = rel_file if self.no_parent else parent_rel_file
                    self.edited_files[file] = remote_rel

                    self.unique_dirs.add(posixpath.dirname(rfilepath))

            if self.verbose:
                progress = int(i / file_len * 100)
                # Print progress bar every 2%
                if progress % 2 == 0 and progress != last:
                    print(".", end="")
                    last = progress

        if self.verbose:
            print(f"] Collection object created with {file_len} entries.")
                
        if self.verbose:
            print("Creating filesystem table")
        with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
            if "filesystem" in table_list:
                new_fs_df = pd.DataFrame(st_dict)
                self._overwrite("filesystem", new_fs_df)
            else:
                self.t.load_reader("Dictionary", collection=st_dict, table_name="filesystem")

            # creating federated table -- 2 columns: local location and remote location
            fed_dict = {"local_location": [self.local_location], "remote_location": [self.remote_location]}
            if "federated" in table_list:
                df = pd.DataFrame(fed_dict)
                self.t.overwrite_table("federated", df)
            else:
                self.t.load_reader("Dictionary", collection=fed_dict, table_name="federated")        
            
            if self.t.active_metadata:
                try:
                    self.t.ingest()
                finally:
                    self.t.active_metadata = OrderedDict()

        if self.verbose:
            print("DSI Index complete!\n")


    def gufi_query_index(self, gufi_prefix, gufi_index, db_path, dsi_table_name, dsi_columns, gufi_columns,
                         collection_name, custom_query=None, isVerbose=False):
        """
        Helper function to query GUFI for metadata and join on the dsi table by uuid

        `gufi_prefix`: the directory where GUFI is installed

        `gufi_index`: the directory where GUFI indexes are

        `db_path`: the full path of the dsi database

        `dsi_table_name`: the DSI table name that has the UUID for each file as a column

        `dsi_columns`: the DSI table columns that should be included in the join with GUFI

        `gufi_columns`: the GUFI columns that should be included in the join with DSI

        `collection_name`: the name that identifies the collection that the DSI database belongs to

        `custom_query`: an sql string to query the dsi and gufi index

        """
        if isVerbose:
            print(f"dsi table name {dsi_table_name}")

        # Try to open existing local database to store filesystem info before copy
        # Open and validate local DSI data store
        t = Terminal()

        f = db_path
        try:
            if isVerbose:
                print("trying db: ", f)
            assert os.path.exists(f)

            with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                t.load_backend('Sqlite', filename=f)
        except Exception:
            print(f"Database {f} not found")
            raise

        got_uuid = False
        try:
            rows = t.query(query=f"select uuid from {dsi_table_name};")
            if len(rows.columns) == 0:
                print(f"uuid column not found in {dsi_table_name}")
            else:
                got_uuid = True
        except Exception:
            print(f"uuid column not found in {dsi_table_name}")

        if not got_uuid:
            t.close()
            return None

        # GUFI Query
        try:
            t.load_backend('Gufi', gufi_prefix=gufi_prefix, gufi_index=gufi_index, dsi_table_name=f"{dsi_table_name}", 
                        dsi_columns=dsi_columns, gufi_columns=gufi_columns, collection_name=collection_name, dsi_db=f)
            metadata = t.query(query=custom_query)
        finally:
            t.close()

        return metadata

    def execute_cmd(self, cmd, cmd_name, timer = False):
        """Internal helper for Sync to call executable actions"""
        process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding='latin-1')

        if timer:
            start = time.time()
            while process.poll() is None:
                elapsed = int(time.time() - start)
                print(f"\rRunning... {elapsed}s elapsed", end="", flush=True)
                time.sleep(10)

        stdout, stderr = process.communicate()
        if process.returncode != 0:
            if 'The following module(s) are unknown: "marfs"' in str(stderr):
                raise RuntimeError("pfcp is not available on this machine")
            elif "too many authentication failures" in str(stderr).lower():
                raise RuntimeError(f"{cmd_name} failed due to multiple incorrect password attempts. Check the password and remote path.") from None
            elif "No credentials" in stderr:
                raise RuntimeError("Kerberos authentication error: No credentials found. Please type 'conduit get' to issue a ticket.\n"
                                   f"Kerberos message: {str(stderr)}") from None
            raise RuntimeError(f"{cmd_name} failed: \n{stderr}") from None
        return stdout


    def change_group(self, local_loc, user_group):
        """Change group permissions for data and db. Only works for OS with Unix (not Windows)"""
        try:
            cmd = ["chgrp", "-R", user_group, local_loc]
            self.execute_cmd(cmd, "changing user group for data", timer=True)

            cmd = ["chgrp", user_group, self.full_db_name]
            self.execute_cmd(cmd, "changing user group for database")
        except Exception as e:
            print("Warning:", str(e))


    def change_permissions(self, local_loc):
        """Change read permissions for data and db. Only works for OS with Unix (not Windows)"""
        try:
            cmd = ["chmod", "-R", "750", local_loc] # 770 to make read/write to all. 750 to make read to all
            self.execute_cmd(cmd, "changing read permissions for data", timer=True)

            cmd = ["chmod", "750", self.full_db_name]
            self.execute_cmd(cmd, "changing read permissions for database")
        except Exception as e:
            print("Warning:", str(e))


    def _remove_staging(self, staging):
        shutil.rmtree(staging, ignore_errors=True)
        if os.path.exists(staging):
            print(f" WARNING: could not fully delete staged files at {staging}. Delete it manually.")


    def _stage_edited_files(self, dir=None):
        """
        Hard-links (or copies) edited files into a new temp folder, laid out the same way they are
        under remote_location. Returns (staging_folder, top_level_entries). Caller must delete the folder.
        """
        local = self.local_location.removesuffix("/")
        base = local if self.no_parent else str(Path(local).parent)
        staging = tempfile.mkdtemp(prefix=".dsi_stage_", dir=dir)
        try:
            for full, rel in self.edited_files.items():
                dest = os.path.join(staging, rel)
                os.makedirs(os.path.dirname(dest), exist_ok=True)
                try:
                    os.link(full, dest)
                except OSError:
                    shutil.copy2(full, dest)
            for root, dirs, _ in os.walk(staging):
                for d in dirs:
                    staged_dir = os.path.join(root, d)
                    shutil.copystat(os.path.join(base, os.path.relpath(staged_dir, staging)), staged_dir)
        except Exception:
            self._remove_staging(staging)
            raise
        return staging, [os.path.join(staging, entry) for entry in os.listdir(staging)]


    @contextmanager
    def _staged_edited_files(self, dir=None):
        """Same as _stage_edited_files, but always deletes the folder afterwards (scp/pscp)."""
        staging, sources = self._stage_edited_files(dir)
        try:
            yield sources
        finally:
            self._remove_staging(staging)


    def move(self, tool="copy", **kwargs):
        self.copy(tool, **kwargs)


    def copy(self, tool="copy", **kwargs):
        """
        Helper function to perform the data copy over using a preferred API
        """
        if any(x is None for x in (self.remote_location, self.local_location)):
            raise RuntimeError("Must successfully run DSI Index before Copy")

        # move additional dbs as well if specified in init
        db_list = [self.full_db_name]
        db_list.extend(self.add_dbs)

        with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
            filesystem_df = self.t.get_table("filesystem")
        if filesystem_df.empty:
            print(" filesystem table not found. Must run Index first.")
            print(" Data copy failed.")
            return

        file_list = filesystem_df["file_abs"].tolist()
        rfile_list = filesystem_df["file_remote"].tolist()

        if tool.lower() not in ["copy", "scp", "rsync", "putty", "conduit", "pfcp"]:
            raise RuntimeError(f"Copy tool '{tool}' not supported")

        # Test remote location validity and try creating folders
        # TODO: iterate through remote/server list here, for now:
        remote_list = [self.remote_location, *sorted(self.unique_dirs)]
        if tool.lower() not in ["scp", "rsync", "putty"]: # Exclude scp and rsync since they create folders differently
            for remote in remote_list:
                if self.verbose:
                    print(f"Testing access to '{remote}' directory.")
                try: # Try for file permissions
                    if os.path.exists(remote): # Check if exists
                        print(f"The directory '{remote}' already exists remotely.")
                    else:
                        path = Path(remote)
                        path.mkdir(parents=True, exist_ok=True)
                        print(f"The directory '{remote}' has been created remotely.")
                except Exception as err:
                    if "input/output error" in str(err).lower():
                        ls_result = subprocess.run(["ls", remote], capture_output=True, text=True, encoding='latin-1')
                        if ls_result.returncode != 0 and "stale file handle" in ls_result.stderr.lower():
                            raise RuntimeError(f"Stale filesystem mount detected, cannot copy data to {remote}")
                        else:
                            raise RuntimeError(f"Input/Output error detected: {err}")
                    raise RuntimeError(f"Error creating remote directory: {err}")

        # TODO: have movement service handle type without user input (cp,scp,rsync,conduit,pfcp,ftp,etc.)
        if tool.lower() == "copy":
            if all(x is None for x in file_list):
                file_list = [str(Path(self.local_location) / s) for s in filesystem_df["file_origin"]]
            if self.edited_files:
                remote_by_local = dict(zip(file_list, rfile_list))
                rfile_list = [remote_by_local[f] for f in self.edited_files]
                file_list = self.edited_files
            for file, file_remote in zip(file_list, rfile_list):
                abspath = os.path.dirname(os.path.abspath(file_remote))
                if not os.path.exists(abspath):
                    if self.verbose:
                        print(" mkdir " + abspath)
                    path = Path(abspath)
                    try:
                        path.mkdir(parents=True)
                    except Exception:
                        raise RuntimeError(f"Unable to create folder {abspath}. Check your access rights")

                if self.verbose:
                    print(" cp " + file + " " + file_remote)
                shutil.copy2(file , file_remote)

            # delete temp columns from filesystem table
            filesystem_df = filesystem_df.drop(columns=["file_abs"], errors="ignore")
            self._overwrite("filesystem", filesystem_df)

            # Database movement
            for dbname in db_list:
                if self.verbose:
                    print(" cp " + dbname + " " + os.path.join(self.remote_location, dbname))
                shutil.copy2(dbname, os.path.join(self.remote_location, dbname))

            print(" Data Copy Complete!")

        elif tool.lower() == "putty":
            putty_session = kwargs.pop("putty_session", "")
            if not isinstance(putty_session, str) or putty_session == "":
                raise ValueError("The putty_session must be provided to use PuTTY for data movement")

            plink = shutil.which("plink.exe") or shutil.which("plink")
            pscp = shutil.which("pscp.exe") or shutil.which("pscp")

            if not plink:
                raise RuntimeError("plink.exe was not found; install the PuTTY tools.")
            if not pscp:
                raise RuntimeError("pscp.exe was not found; install the PuTTY tools.")

            # making remote dir
            print("Creating remote directory if it doesn't exist")
            if self.verbose:
                print(f' plink -v -no-antispoof -load {putty_session} "mkdir -p {self.remote_location}"' )
            # create all remote dirs at once --- only creates multiple if edited files in index
            quoted_dirs = " ".join(shlex.quote(path) for path in remote_list)
            remote_command = f"mkdir -p -- {quoted_dirs}"
            cmd = [plink, "-v", "-no-antispoof", "-load", putty_session, remote_command]
            try:
                result = subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=20)
            except subprocess.TimeoutExpired as exc:
                def as_text(value):
                    if value is None:
                        return ""
                    if isinstance(value, bytes):
                        return value.decode(errors="replace")
                    return value
                stdout = as_text(exc.stdout)
                stderr = as_text(exc.stderr)
                if "GSSAPI authentication initialisation failed" in stderr:
                    raise RuntimeError("Need to set CAPI Cert for your session in PuTTY app:\n\n"
                    "1. Open PuTTY app, select the session you were using and 'Load' it. Remember the Host Name field.\n"
                    "2. Select 'Default Settings' session and click 'Load'\n"
                    "3. On the left bar, go to Connection -> SSH -> Certificate screen\n"
                    "4. Check box for 'Attempt certificate authentication'"
                    "5. Select 'Set CAPI Cert' and follow pop-up window prompts\n"
                    "6. On the left bar, scroll up to 'Session'\n"
                    "7. Select 'Default Settings' session again and click 'Save'\n"
                    "8. Delete your previous session (if any)."
                    "9. Select 'Default Settings' session and click 'Load'"
                    "10. Complete 'Host Name' & 'Saved Sessions' fields for your PuTTY session and click 'Save'") from None
                if "Using username" not in stderr:
                    raise RuntimeError("The PuTTY session's Host Name must be 'username@hpc_name'. Update the Host Name field in the PuTTY app") from None
                elif any("The host key is not cached for this server" in text for text in (stdout, stderr)):
                    raise RuntimeError("If first connection to this HPC, you must first click 'Open' in the PuTTY app to trust the host") from None
                else:
                    raise RuntimeError("Timed out in creating remote directory. Try again.") from None
            if "Host does not exist" in result.stderr:
                raise RuntimeError("The PuTTY session or Host Name does not exist. Please check spelling and that the session is saved in the PuTTY app")
            if "Using username" not in result.stderr:
                raise RuntimeError("The PuTTY session's Host Name must be 'username@hpc_name'. Update the Host Name field in the PuTTY app")
            if any(msg in (result.stdout + result.stderr) for msg in ("Connection abandoned.", "User aborted at host key verification")):
                raise RuntimeError("On first connection to this HPC, you must enter 'y' to trust the host. Try again.")
            if result.returncode != 0:
                raise RuntimeError(f"Creating remote dir failed: \n{result.stderr}") from None

            # File movement
            self.local_location = self.local_location.removesuffix("/")
            if self.edited_files:
                with self._staged_edited_files() as sources:
                    cmd = [pscp, "-r", "-p", *sources, f"{putty_session}:{self.remote_location}"]
                    if self.verbose:
                        print()
                        print(*cmd)
                    stdout = self.execute_cmd(cmd, "Moving edited data with PuTTY")
            else:
                cmd = [pscp, "-r", "-p", f'{self.local_location}', f'{putty_session}:{self.remote_location}']
                if self.verbose:
                    print()
                    print(*cmd)
                stdout = self.execute_cmd(cmd, "Moving data with PuTTY")
            print(" DSI PuTTY data movement complete.")

            # delete temp columns from filesystem table
            filesystem_df = filesystem_df.drop(columns=["file_abs"], errors="ignore")
            self._overwrite("filesystem", filesystem_df)

            # Database movement
            for index, dbname in enumerate(db_list):
                if index == 0:
                    with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                        self.t.unload_backend()
                full_db_path = str(Path.cwd() / dbname)
                full_remote_db_path = str(PurePosixPath(self.remote_location) / dbname)
                cmd = [pscp, "-p", f'{full_db_path}', f'{putty_session}:{full_remote_db_path}']
                if self.verbose:
                    print()
                    print(*cmd)
                stdout = self.execute_cmd(cmd, "Moving database with PuTTY")
            with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                self.t.load_backend(self.backend_name, filename=self.full_db_name)
            print(" DSI PuTTY database movement complete.")

        elif tool.lower() == "scp":
            try:
                host_part, path_part = self.remote_location.split(":", 1)
            except ValueError:
                raise ValueError("Remote path must be in the format user@host:/absolute/path")

            if not path_part.startswith("/") and "nt" not in os.name:
                raise ValueError("Remote path must be absolute (starting with /)")

            # making remote dir
            print("Creating remote directory if it doesn't exist")
            if self.verbose:
                print(" ssh "+ str(host_part) + " \"mkdir -p " + path_part + "\"")
            # create all remote dirs at once --- only creates multiple if edited files in index
            quoted_dirs = " ".join(shlex.quote(path.removeprefix(host_part + ":")) for path in remote_list)
            remote_command = f"mkdir -p -- {quoted_dirs}"
            cmd = ["ssh", host_part, remote_command]
            self.execute_cmd(cmd, "Creating remote dir")

            # File movement
            if self.edited_files:
                with self._staged_edited_files() as sources:
                    cmd = ["scp", "-rp", *sources, self.remote_location]
                    if self.verbose:
                        print()
                        print(*cmd)
                    stdout = self.execute_cmd(cmd, "scp edited data")
            else:
                cmd = ["scp", "-rp", self.local_location, self.remote_location]
                if self.verbose:
                    print()
                    print(*cmd)
                self.execute_cmd(cmd, "scp data")
            print(" DSI SCP data movement complete.")

            filesystem_df["file_remote"] = filesystem_df["file_remote"].str.replace(host_part+":", "", regex=False)
            # delete temp columns from filesystem table
            filesystem_df = filesystem_df.drop(columns=["file_abs"], errors="ignore")
            # remove username@hostname from remote_location column in federated table
            federated_df = self.t.get_table("federated")
            federated_df["remote_location"] = federated_df["remote_location"].str.replace(host_part+":", "", regex=False)

            self._overwrite(["federated", "filesystem"], [federated_df, filesystem_df])

            # Database movement
            for index, dbname in enumerate(db_list):
                # windows scp must first close project db before moving it
                if os.name == "nt" and index == 0:
                    with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                        self.t.unload_backend()
                cmd = ["scp", "-p", dbname, posixpath.join(self.remote_location, dbname)]
                if self.verbose:
                    print()
                    print(*cmd)
                self.execute_cmd(cmd, "scp database")
            if os.name == "nt":
                with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                    self.t.load_backend(self.backend_name, filename=self.full_db_name)
            print(" DSI SCP database movement complete.")
        
        elif tool.lower() == "rsync":
            try:
                host_part, path_part = self.remote_location.split(":", 1)
            except Exception:
                raise ValueError("Remote location must be in the format user@host:/absolute/path")

            if not path_part.startswith("/"):
                raise ValueError("Remote path must be absolute (starting with /)")

            # File movement
            self.local_location = self.local_location.removesuffix("/")
            mkdir_first = f"--rsync-path=mkdir -p -- {shlex.quote(path_part)} && rsync"
            if self.edited_files:
                base = self.local_location if self.no_parent else str(Path(self.local_location).parent)
                # paths relative to base, e.g. data/sub/b.txt
                with tempfile.NamedTemporaryFile("w", delete=False, suffix=".txt") as fh:
                    fh.write("\0".join(self.edited_files.values()))
                    files_from = fh.name
                cmd = ["rsync", "-avs", mkdir_first, "--from0", f"--files-from={files_from}", base, self.remote_location]
                if self.verbose:
                    print(*cmd)
                try:
                    self.execute_cmd(cmd, "rsync data")
                finally:
                    os.remove(files_from)
            else:
                cmd = ["rsync", "-avs", mkdir_first, self.local_location, self.remote_location]
                if self.verbose:
                    print(*cmd)
                self.execute_cmd(cmd, "rsync data")
            print(" DSI Rsync data movement complete.")

            filesystem_df["file_remote"] = filesystem_df["file_remote"].str.replace(host_part+":", "", regex=False)
            # delete temp columns from filesystem table
            filesystem_df = filesystem_df.drop(columns=["file_abs"], errors="ignore")
            # remove username@hostname from remote_location column in federated table
            federated_df = self.t.get_table("federated")
            federated_df["remote_location"] = federated_df["remote_location"].str.replace(host_part+":", "", regex=False)

            self._overwrite(["federated", "filesystem"], [federated_df, filesystem_df])
            
            # Database movement
            for dbname in db_list:
                cmd = ["rsync", "-avs", dbname, self.remote_location]
                if self.verbose:
                    print()
                    print(*cmd)
                self.execute_cmd(cmd, "rsync database")
            print(" DSI Rsync database movement complete.")
        
        elif tool.lower() == "conduit":
            # Test Kerberos
            if self.verbose:
                print( "Testing: klist")
            cmd = ['klist']
            stdout = self.execute_cmd(cmd, "Testing klist")
            if "No credentials" in stdout:
                print("Kerberos authentication error: No credentials found. Please type 'conduit get' to reissue a ticket.")
                raise RuntimeError("Kerberos message: " + str(stdout))

            shell = os.environ.get("SHELL")
            result = subprocess.run(["module avail conduit"], shell=True, executable=shell, capture_output=True)
            if "conduit/conduit-x86_64" not in str(result.stderr):
                raise RuntimeError("Conduit not available in this environment")
            
            try:
                result = subprocess.run(["bash", "-lc", "type conduit"], capture_output=True, text=True)
                conduit_cmd = str(result.stdout).split()
                for idx, s in enumerate(conduit_cmd):
                    if "/" in s:
                        conduit_cmd = conduit_cmd[idx:idx+3]
                        break
            except Exception as e:
                raise RuntimeError("Conduit not available in this environment: " + str(e)) from None

            if self.verbose:
                print("Testing Conduit: conduit get")
            cmd = [*conduit_cmd, "get"]
            try:
                result = subprocess.run(cmd, timeout=15)
            except subprocess.TimeoutExpired:
                raise RuntimeError("Conduit not authenticated. Please type 'conduit get' to issue a ticket.") from None

            try:
                base_cmd = [*conduit_cmd, 'cp','-r']
                # File Movement
                staging = None
                if self.edited_files:
                    parent = str(Path(self.local_location.removesuffix("/")).parent)
                    staging, sources = self._stage_edited_files(dir=parent)
                    cmd = base_cmd + [*sources, self.remote_location]
                else:
                    cmd = base_cmd + [self.local_location, self.remote_location]

                if self.verbose:
                    print("conduit cp -r " + self.local_location + " " + self.remote_location)
                try:
                    stdout = self.execute_cmd(cmd, "Conduit copy data")
                finally:
                    if staging:
                        self._remove_staging(staging)

                if "finalized" in stdout.lower():
                    print(" DSI-Conduit data movement job complete.")
                else:
                    print(" WARNING: DSI-Conduit data movement job may not be complete")

                # delete temp columns from filesystem table
                filesystem_df = filesystem_df.drop(columns=["file_abs"], errors="ignore")
                self._overwrite("filesystem", filesystem_df)

                # Database Movement
                for dbname in db_list:
                    if self.verbose:
                        print("conduit cp " + dbname + " " + posixpath.join(self.remote_location, dbname))
                    cmd = base_cmd + [dbname, posixpath.join(self.remote_location, dbname)]
                    stdout = self.execute_cmd(cmd, "Conduit copy database")
                    if "finalized" in stdout.lower():
                        print(" DSI-Conduit database movement job complete.")
                    else:
                        print(" WARNING: DSI-Conduit database movement job may not be complete")

                print("Type 'conduit get' to track status of both jobs.")
                print("  If 'WaitingForLease' status, data move is in queue.")
                print("  If 'Error' status, type 'conduit error <TRANSFER_ID>' to view detailed error output.")

            except Exception as e:
                raise RuntimeError(f"Conduit failed with error: {str(e)} ")

        elif tool.lower() == "pfcp":
            # File Movement
            if self.verbose:
                print("pfcp -R " + self.local_location + " " + self.remote_location)
            q = shlex.quote
            staging = None
            if self.edited_files:
                parent = str(Path(self.local_location.removesuffix("/")).parent)
                staging, sources = self._stage_edited_files(dir=parent)
                copies = " && ".join(f"pfcp -R {q(src)} {q(self.remote_location)}" for src in sources)
                pfcp_data_cmd = f"module load marfs && {copies}"
            else:
                pfcp_data_cmd = f"module load marfs && pfcp -R {q(self.local_location)} {q(self.remote_location)}"
            try:
                self.execute_cmd(["bash", "-lc", pfcp_data_cmd], "pfcp move data")
            finally:
                if staging:
                    self._remove_staging(staging)
            print(" DSI submitted pfcp data movement job.")

            # delete temp columns from filesystem table
            filesystem_df = filesystem_df.drop(columns=["file_abs"], errors="ignore")
            self._overwrite("filesystem", filesystem_df)

            # Database Movement
            for dbname in db_list:
                remote_db = posixpath.join(self.remote_location, dbname)
                if self.verbose:
                    print("pfcp " + dbname + " " + remote_db)
                pfcp_db_cmd = f"module load marfs && pfcp {q(dbname)} {q(remote_db)}"
                self.execute_cmd(["bash", "-lc", pfcp_db_cmd], "pfcp move database")
                print(" DSI submitted pfcp database movement job.")

        elif tool.lower() == "ftp":
            # delete temp columns from filesystem table -- do after data has been moved
            filesystem_df = filesystem_df.drop(columns=["file_abs"], errors="ignore")
            self._overwrite("filesystem", filesystem_df)

        elif tool.lower() == "git":
            # delete temp columns from filesystem table -- do after data has been moved
            filesystem_df = filesystem_df.drop(columns=["file_abs"], errors="ignore")
            self._overwrite("filesystem", filesystem_df)

        else:
            raise TypeError(f"Data movement format not supported:, Type: {tool}")


    def dircrawl(self,filepath, verbose=False):
        """
        Crawls the root 'filepath' directory and returns files

        `filepath`: source filepath to be crawled

        `return`: returns crawled file-list
        """
        start_time = time.perf_counter()

        file_list = []
        for root, dirs, files in os.walk(filepath):
            if verbose:
                print(f"Crawling directory: {root}")
                print(f"  Found {len(files)} files, {len(dirs)} subdirectories")

            for f in files: # Append root-level files
                file_list.append(os.path.join(root, f))

        elapsed = time.perf_counter() - start_time

        if verbose:
            print(f"\nFinished crawling: {filepath}")
            print(f"Total files found: {len(file_list)}")
            print(f"Runtime: {elapsed:.2f} seconds")

        return file_list


    def dircrawl2(self, filepath: str, verbose: bool = False, workers: int = 1) -> Iterator[tuple[str, os.stat_result]]:
        """
        Yields (path, os.stat result) for every regular file under filepath.
        workers > 1 scans folders in parallel threads, which helps on network filesystems
        (NFS/Lustre/GPFS) but is slower on local disks.
        """
        start = time.perf_counter()

        def scan(path):
            files, subdirs = [], []
            try:
                with os.scandir(path) as it:
                    for entry in it:
                        try:
                            if entry.is_dir(follow_symlinks=False):
                                subdirs.append(entry.path)
                            elif entry.is_file(follow_symlinks=False):
                                files.append((entry.path, os.stat(entry.path)))
                        except (PermissionError, FileNotFoundError):  # deleted/unreadable mid-crawl
                            continue
            except (PermissionError, FileNotFoundError):
                pass
            return files, subdirs

        if workers <= 1:
            stack = [filepath]
            while stack:
                files, subdirs = scan(stack.pop())
                yield from files
                stack.extend(subdirs)
                if verbose:
                    for d in subdirs:
                        print(f"Crawling directory: {d}")
        else:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                pending = {pool.submit(scan, filepath)}
                while pending:
                    done, pending = wait(pending, return_when=FIRST_COMPLETED)
                    for fut in done:
                        files, subdirs = fut.result()
                        yield from files
                        pending |= {pool.submit(scan, d) for d in subdirs}
                        if verbose:
                            for d in subdirs:
                                print(f"Crawling directory: {d}")

        if verbose:
            print(f"\nFinished crawling: {filepath}")
            print(f"Runtime: {time.perf_counter() - start:.2f} seconds")


    # def dircrawl2(self, filepath: str, verbose: bool = False) -> Iterator[str]:
    #     start = time.perf_counter()

    #     # iterative stack avoids deep recursion limits
    #     stack = [filepath]
    #     while stack:
    #         path = stack.pop()
    #         try:
    #             with os.scandir(path) as it:
    #                 for entry in it:
    #                     # follow_symlinks=False avoids surprises and extra stat calls
    #                     if entry.is_dir(follow_symlinks=False):
    #                         if verbose:
    #                             print(f"Crawling directory: {entry.path}")
    #                         stack.append(entry.path)
    #                     elif entry.is_file(follow_symlinks=False):
    #                         yield entry.path
    #         except (PermissionError, FileNotFoundError):
    #             # permissions/races happen a lot at scale
    #             continue

    #     if verbose:
    #         print(f"\nFinished crawling: {filepath}")
    #         print(f"Runtime: {time.perf_counter() - start:.2f} seconds")


    def get(self, config_file: str, workspace_folder: str):
        '''
        Helper function that searches remote location-based input config file, and retrieves metadata that contains DSI databases
        '''
        if not os.path.exists(config_file):
            raise ValueError(f"{config_file} does not exist. Please check the filepath and try again.")
        
        suffix = Path(config_file).suffix.lower()
        # Check if config file is YAML - contains paths to CSV files
        if suffix in [".yaml", ".yml"]:
            try:
                yaml_path = Path(config_file)
                config_data = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
                
                base_path = str(Path(yaml_path).parent)
            except yaml.YAMLError:
                raise ValueError(f"Invalid YAML file {yaml_path}. Please check the yaml file and try again.")
        elif suffix == ".csv":
            filename = str(Path(config_file).name)
            config_data = {  
                            'repo_paths': [filename], 
                            'workspace_folder': workspace_folder, 
                            'download_limit': 10485760, 
                            'conflict_resolution': 'keep_latest'}
            base_path = str(Path(config_file).parent)
        else:
            raise ValueError("Config file must be a YAML or CSV file")
        
        # Create a folder for the databases if it doesn't exist, or use the provided one
        if not workspace_folder:
            _workspace_folder = config_data.get("workspace_folder", "")
            workspace_folder = _workspace_folder or f"_dsi_datasets_folder_{uuid.uuid4().hex[:8]}"

        downloaded_dbs = federate_datasets(workspace_folder, config_data, base_path)

        if downloaded_dbs:
            df = pd.DataFrame(downloaded_dbs)
            df = df[["location_type", "location", "name", "workspace_folder", "folder_hash", "local_path", "submitter_name"]]
            df = df.rename(columns={"name": "db_name", "local_path": "local_db_path"})

            # Create 'federation' table in db
            curr_tables = self.t.list(True)
            if "federation" in curr_tables:
                # TODO: currently overwrites existing federation table
                federation_df = self.t.get_table("federation")
                federation_df = pd.concat([federation_df, df], ignore_index=True).drop_duplicates()
                self.t.overwrite_table("federation", federation_df)
            else:
                with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                    self.t.load_reader("Dataframe", collection=df, table_name="federation")
                    self.t.ingest()
                    self.t.active_metadata = OrderedDict()


    def get_data(self, db_name: str, workspace_folder: str | None = None, subset_remote_files: list | None = None):
        curr_tables = self.t.list(True)
        if "federation" not in curr_tables or self.t.get_table("federation").empty:
            raise RuntimeError("Must first download DSI databases with the get() function")
        if " " in db_name or "'" in db_name:
            raise ValueError("Input db_name cannot have spaces or single quotes (')")
        db_data = self.t.query(query=f"SELECT * FROM federation WHERE db_name LIKE '%{db_name}%'")
        
        if db_data.empty:
            raise ValueError(f"Could not find a downloaded database named '{db_name}'")

        if len(db_data) > 1:
            try:
                print(f"\nMultiple local databases were found with the name `{db_name}`:")
                for idx, row in db_data.iterrows():
                    print(f"{idx+1}) {row['local_db_path']}")
                db_idx = input("\n -- Select which database's data to download (enter number): ")
                db_idx = int(db_idx)
                if not (1 <= db_idx <= len(db_data)):
                    print(" -- ERROR: Invalid selection. Skipping data download.")
                    return
            except (KeyboardInterrupt, EOFError):
                print("\n -- Interrupted while entering database selection. Skipping data download.\n")
                return
            except ValueError:
                print(f" -- ERROR: Input must be a number between 1 and {len(db_data)} (inclusive). Skipping data download.\n")
                return
            db_data = db_data.iloc[int(db_idx)-1]
        else:
            db_data = db_data.iloc[0]

        t2 = Terminal()
        backend_name = self.t.identify_backend(db_data["local_db_path"])
        if backend_name is None:
            raise RuntimeError(f"Error opening retrieved database: {db_data['local_db_path']}")
        with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
            t2.load_backend(backend_name, filename=db_data["local_db_path"])

        try:
            db_tables = t2.list(True)
            if "filesystem" not in db_tables or "federated" not in db_tables:
                raise ValueError(f"Cannot download data from '{db_name}' because it has not been indexed by DSI.")
            remote_loc = t2.get_table("federated")["remote_location"].iloc[0]

            with open(f'{db_data["workspace_folder"]}/host_usernames.json', "r", encoding="utf-8") as f:
                host_username = yaml.safe_load(f)
            username = (host_username or {}).get(db_data['location'], "")

            if not workspace_folder:
                workspace_folder = f"_dsi_datasets_folder_{uuid.uuid4().hex[:8]}"
            
            # add unique hash to download data
            workspace_folder = os.path.join(workspace_folder, db_data["folder_hash"])

            # if data files are URLs, then download them from filesystem, not using federated
            def is_url(s):
                try:
                    result = urlparse(s)
                    return all([result.scheme, result.netloc])
                except Exception:
                    return False

            if is_url(remote_loc):
                remote_files = t2.get_table("filesystem")["file_remote"].tolist()
                if subset_remote_files is not None:
                    select_files = list(set(remote_files) & set(subset_remote_files))
                    remote_files = select_files
                    if len(subset_remote_files) != len(select_files):
                        missing_files = list(set(subset_remote_files) - set(select_files))
                        print("WARNING: These remote files do not exist:", ", ".join(missing_files))
                parent_url = os.path.commonprefix(remote_files)
                for remote_url in remote_files:
                    # Downloading each file from filesystem
                    db_info, username = pull_data(db_data["location_type"], db_data["location"], remote_url, 
                                                workspace_folder, username, internal_use=True, parent_hash=parent_url)
                    new_folder = Path(db_info.pop("new_db_folder"))
                    if new_folder.is_dir() and not any(new_folder.iterdir()):
                        new_folder.rmdir()
            else:
                if subset_remote_files is not None:
                    remote_files = t2.get_table("filesystem")["file_remote"]
                    select_files = list(set(remote_files) & set(subset_remote_files))
                    if len(subset_remote_files) != len(select_files):
                        missing_files = list(set(subset_remote_files) - set(select_files))
                        print("WARNING: These remote files do not exist:", ", ".join(missing_files))
                    for remote_file in select_files:
                        db_info, username = pull_data(db_data["location_type"], db_data["location"], remote_file, 
                                                    workspace_folder, username, internal_use=True)
                        new_folder = Path(db_info.pop("new_db_folder"))
                        if new_folder.is_dir() and not any(new_folder.iterdir()):
                            new_folder.rmdir()
                else:
                    # Currently pulling all referenced data -- eventually allow user to download certain data
                    db_info, username = pull_data(db_data["location_type"], db_data["location"], remote_loc, 
                                                workspace_folder, username, internal_use=True)
                    new_folder = Path(db_info.pop("new_db_folder"))
                    if new_folder.is_dir() and not any(new_folder.iterdir()):
                        new_folder.rmdir()
        finally:
            t2.close()

    def gen_uuid(self, st):
        '''
        Generates a unique file identifier using the os.stat data object as the input

        '''
        inode=st.st_ino
        ctime=st.st_ctime
        unique_str = f"{inode}-{ctime}"

        file_uuid = uuid.uuid5(uuid.NAMESPACE_URL, unique_str)
        #print(f"UUID:{file_uuid}")
        return str(file_uuid)



class TarFile:
    def __init__(self, tar_name, local_files, local_tmp_dir = 'tmp'):
        self.tar_name = tar_name
        self.local_tmp_dir = local_tmp_dir
        self.local_files = local_files
        self.create_tar(self.local_files)

    def create_tar(self, local_files=[]):
        """
        Creates a tar file and returns the index

        tar_name: name of the tar file to create with .tar.gz as the extension
        local_files: a list of files with full paths to include

        The tar file will be created in the local_tmp_dir directory
        """

        if not os.path.exists(self.local_tmp_dir):
            try:
                os.mkdir(self.local_tmp_dir)
            except Exception as err:
                print(f"Unexpected {err=}, {type(err)=}")

        self.tar_path = self.local_tmp_dir + "/" + self.tar_name
        tar = tarfile.open(self.tar_path, "w:gz")
        for f in local_files:
            tar.add(f)
        tar.close()

        # Create an index. Taken from: https://stackoverflow.com/questions/2018512/reading-tar-file-contents-without-untarring-it-in-python-script
        tar = tarfile.open(self.tar_path)
        index = {i.name: i for i in tar.getmembers()}
        self.tar_index = ""
        for file_name, file_data in index.items():
            self.tar_index += "%s : %d\n" % (file_name, file_data.size)

        return True

    def get_index(self):
        return self.tar_index

    def get_full_path(self):
        return self.tar_path

    def get_name(self):
        return self.tar_name



class HPSSSync:
    """
    A class defined to assist in HPSS data management activities for DSI

    Sync is where data movement functions such as copy (to HPSS) and
    sync (local filesystem with remote) exist.
    """
    def __init__(self, project_name="test"):
        self.project_name = project_name
        self.remote_dir = None
        self.local_files = []
        self.tar_files = []

    def index(self, local_files, remote_dir, tar_name, isVerbose=False):
        """
        Helper function to gather local file information and to create a tar that should
        be in remote_dir or will be copied to the remote directory

        local_files: a list of files or directories to add to a tar
        remote_dir: a directory on HPSS that has or will have the tar file
        """

        if isVerbose:
            print("loc: "+ str(local_files) + " hpss remote: "+remote_dir)

        # Tar the local_files list
        tar_file = TarFile(tar_name, local_files)
        self.local_files = local_files
        self.remote_dir = remote_dir
        self.tar_files.append(tar_file)
        st_list = []

        # Create ordered dictionary to store file information
        # Create ordered dictionary
        st_dict = OrderedDict()
        st_dict['file_origin'] = []
        st_dict['size']= []
        st_dict['modified_time'] = []
        st_dict['created_time'] = []
        st_dict['accessed_time'] = []
        st_dict['mode'] = []
        st_dict['inode'] = []
        st_dict['device'] = []
        st_dict['n_links'] = []
        st_dict['uid'] = []
        st_dict['gid'] = []
        st_dict['file_remote'] = []

        for tar_file in self.tar_files:
            st = os.stat(tar_file.get_full_path())
            # append future location to st
            st_dict['file_origin'].append(tar_file.get_full_path())
            st_dict['size'].append(st.st_size)
            st_dict['modified_time'].append(st.st_mtime)
            st_dict['created_time'].append(st.st_ctime)
            st_dict['accessed_time'].append(st.st_atime)
            st_dict['mode'].append(st.st_mode)
            st_dict['inode'].append(0)
            st_dict['device'].append(st.st_dev)
            st_dict['n_links'].append(st.st_nlink)
            st_dict['uid'].append(st.st_uid)
            st_dict['gid'].append(st.st_gid)
            st_dict['file_remote'].append(self.remote_dir + "/" + tar_file.get_name())
            st_list.append(st)

        # Try to open existing local database to store filesystem info before copy
        # Open and validate local DSI data store
        t = Terminal()

        f = self.project_name+".db"
        try:
            if isVerbose:
                print("trying db: ", f)
            assert os.path.exists(f)

            with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                t.load_backend('Sqlite', filename=f)
        except Exception:
            print(f"Database {f} not found")
            raise

        # See if filesystem exists
        fs_t = t.get_table("filesystem_hpss")
        if fs_t.empty:
            if isVerbose:
                print("Creating new hpss Filesystem table")
            # Create new filesystem collection with origin and remote locations
            # Stage data for ingest
            # Transpose the OrderedDict to a list of row dictionaries
            num_rows = len(next(iter(st_dict.values()))) # Assume all columns are of equal length
            rows = []

            for i in range(num_rows):
                row = {col: values[i] for col, values in st_dict.items()}
                rows.append(row)
            # Temporary csv to ingest
            output_file = '.fs.csv'
            with open(output_file, mode='w', newline='') as csvfile:
                writer = csv.DictWriter(csvfile, fieldnames=st_dict.keys())
                writer.writeheader()
                writer.writerows(rows)

            # Add filesystem table
            t.load_reader('Csv', filenames=".fs.csv", table_name="filesystem_hpss")
            t.ingest()
            os.remove(".fs.csv")

        t.close()

    def move(self, tool="copy", isVerbose=False, **kwargs):
        self.copy(tool,isVerbose, **kwargs)

    def copy(self, tool="copy", isVerbose=False, **kwargs):
        """
        Helper function to perform the
        data copy over using a preferred API
        """
        # See if FS table has been created
        t = Terminal()

        f = self.project_name+".db"
        try:
            if isVerbose:
                print("trying db: ", f)
            assert os.path.exists(f)

            with open(os.devnull, 'w') as fnull, redirect_stdout(fnull):
                t.load_backend('Sqlite', filename=f)
        except Exception:
            print(f"Database {f} not found")
            raise

        # See if filesystem exists
        fs_t = t.get_table("filesystem_hpss")
        if fs_t.empty:
            print( " Filesystem table not found. Try running Index first.")
            print( " Data copy failed. ")
            t.close()
            return

        t.close()

        hpss_files = {}
        for f in self.tar_files:
            hpss_files[self.remote_dir + "/" + f.get_name()] = f.get_full_path()
            if isVerbose:
                print( " copying " + f.get_full_path() + " to: " + self.remote_dir)

        t.load_backend('HPSS', hpss_files=hpss_files)
        # Data movement via the hsi HPSS commands
        t.ingest()
        t.close()
        print( " Data Copy Complete! ")
