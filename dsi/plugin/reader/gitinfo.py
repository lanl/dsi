from dsi.plugin.reader import Environment


class GitInfo(Environment):
    """
    A Plugin to capture Git information.

    Adds the current git remote and git commit to metadata.
    """

    def __init__(self, git_repo_path='./', **kwargs) -> None:
        """ Initializes the git repo in the given directory and access to git commands """
        super().__init__()
        import git.exc
        try:
            from git import Repo
            self.repo = Repo(git_repo_path, search_parent_directories=True)
        except git.exc.InvalidGitRepositoryError:
            raise Exception(f"Git could not find .git/ in {git_repo_path}. GitInfo must be given a repo base path (default is working dir)")

    def add_rows(self) -> None:
        self.posix_info["git_remote"] = [self.repo.git.remote("-v")]
        self.posix_info["git_commit"] = [self.repo.git.rev_parse("--short", "HEAD")]
        self.set_schema(self.posix_info)
