package resources

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/repos/v1"
	"github.com/databricks/sdk-go/workspacefiles/v1"
)

// RepoState represents the full state of a Databricks repo. head_commit_id and
// id are computed by the service.
type RepoState struct {
	dsc.ExistProperty
	Path         string `json:"path" description:"Desired path for the repo in the workspace. If the repo is in /Repos, the path must be in the format /Repos/{folder}/{repo-name}."`
	URL          string `json:"url,omitempty" description:"URL of the remote Git repository to link. Required when creating a new repo."`
	Provider     string `json:"provider,omitempty" description:"Git provider (case-insensitive). Valid values: gitHub, bitbucketCloud, gitLab, azureDevOpsServices, gitHubEnterprise, bitbucketServer, gitLabEnterpriseEdition, awsCodeCommit."`
	Branch       string `json:"branch,omitempty" description:"Branch to check out. When omitted on create, the repository default branch is used."`
	HeadCommitID string `json:"head_commit_id,omitempty" dsc:"readOnly" description:"SHA-1 hash of the current HEAD commit. (read-only)"`
	ID           int64  `json:"id,omitempty" dsc:"readOnly" description:"Databricks numeric ID of the repo object in the workspace. (read-only)"`
}

// ExportName names an exported repo after its workspace path, which is what
// identifies it.
func (s RepoState) ExportName() string {
	return s.Path
}

func repoConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:        "LibreDsc.Databricks/Repo",
		Version:     resourceVersion(),
		Description: "Manage Databricks Git folders (repos)",
		Tags:        []string{"databricks", "repo", "git", "workspace"},
		SetReturn:   dsc.SetReturnStateAndDiff,
		ExitCodes:   databricksExitCodes(),
		// Export walks the whole workspace tree and ignores its filter
		// argument, so the engine filters the results.
		ExportFilter: dsc.ExportFilterEngine,
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Databricks Git folders linked to a remote repository.",
			AllowAdditionalProperties: true,
		},
	}
}

// RepoHandler handles Repo resource operations. head_commit_id is a computed
// property that is never part of desired state and branch is plain value
// equality, so no Testable is implemented — the DSC synthetic test suffices.
type RepoHandler struct{}

// repoClients bundles the two API clients the resource needs: the workspace
// file tree for path lookups and the repos API for Git metadata.
type repoClients struct {
	files *workspacefiles.Client
	repos *repos.Client
}

func newRepoClients(ctx context.Context) (*repoClients, error) {
	files, err := workspaceClient(ctx, workspacefiles.NewClient)
	if err != nil {
		return nil, err
	}
	r, err := workspaceClient(ctx, repos.NewClient)
	if err != nil {
		return nil, err
	}
	return &repoClients{files: files, repos: r}, nil
}

// repoAliasPath returns the other form of a workspace path: legacy /Repos/...
// paths gain the canonical /Workspace prefix and vice versa. Both forms name
// the same object, but not every workspace generation resolves both.
func repoAliasPath(path string) string {
	const workspacePrefix = "/Workspace"
	if strings.HasPrefix(path, workspacePrefix+"/") {
		return strings.TrimPrefix(path, workspacePrefix)
	}
	return workspacePrefix + path
}

// notARepo reports whether a failed repos/get is the API's answer that the
// workspace object is not a Git folder: the object is unknown to the Repos
// API (not found), or its ID is rejected as a bad request. Any other failure
// (authentication, permission, throttling, a server or network error) leaves
// the question open.
func notARepo(err error) bool {
	return isNotFound(err) || apiStatusIs(err, http.StatusBadRequest)
}

// repoNotFound returns the missing state for a path. It echoes back the
// requested settings so the missing state is self-describing.
func repoNotFound(in *RepoState) (RepoState, error) {
	logInfof(MsgNotFound, "Repo", "path="+in.Path)
	return dsc.NotFound(RepoState{
		Path:     in.Path,
		URL:      in.URL,
		Provider: in.Provider,
		Branch:   in.Branch,
	}, "Repo", "path="+in.Path)
}

func (h *RepoHandler) Get(ctx context.Context, in RepoState) (RepoState, error) {
	if err := requireFields(field{"path", in.Path}); err != nil {
		return in, err
	}

	c, err := newRepoClients(ctx)
	if err != nil {
		return in, err
	}

	logDebugf(MsgLookup, "Repo", "path="+in.Path)
	obj, err := c.files.GetStatus(ctx, workspacefiles.GetStatusRequest{Path: new(in.Path)})
	if isNotFound(err) {
		// Some workspace generations only resolve one of the two path
		// aliases (/Repos/... vs /Workspace/Repos/...); try the other form
		// before declaring the repo missing. Only a "does not exist" answer
		// justifies the second attempt: any other failure says nothing about
		// the path and is returned below.
		obj, err = c.files.GetStatus(ctx, workspacefiles.GetStatusRequest{Path: new(repoAliasPath(in.Path))})
	}
	if err != nil {
		if isNotFound(err) {
			return repoNotFound(&in)
		}
		return in, fmt.Errorf("failed to look up workspace path %q: %w", in.Path, err)
	}

	info, err := c.repos.GetRepo(ctx, repos.GetRepoRequest{Id: obj.ObjectId})
	if err != nil {
		// The path exists but holds something that is not a Git folder, or
		// the repo was removed since the lookup.
		if notARepo(err) {
			return repoNotFound(&in)
		}
		return in, fmt.Errorf("failed to get the repo at %q: %w", in.Path, err)
	}

	state := repoResponseToState(info)
	// Keep the caller's path form; the Repos API may report the canonical
	// /Workspace-prefixed alias, which would show up as a spurious diff.
	state.Path = in.Path
	return state, nil
}

func (h *RepoHandler) Set(ctx context.Context, desired RepoState) (RepoState, error) {
	if err := requireFields(field{"path", desired.Path}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	r, err := workspaceClient(ctx, repos.NewClient)
	if err != nil {
		return desired, err
	}

	if !current.ShouldExist() {
		logInfof(MsgCreate, "Repo", "path="+desired.Path)
		if err := requireFields(
			field{"url", desired.URL},
			field{"provider", desired.Provider},
		); err != nil {
			return desired, err
		}

		created, err := r.CreateRepo(ctx, repos.CreateRepoRequest{
			Url:      new(desired.URL),
			Provider: new(desired.Provider),
			Path:     new(desired.Path),
		})
		if err != nil {
			return desired, err
		}

		afterState := RepoState{
			ID:           deref(created.Id),
			Path:         desired.Path,
			URL:          deref(created.Url),
			Provider:     deref(created.Provider),
			Branch:       deref(created.Branch),
			HeadCommitID: deref(created.HeadCommitId),
		}
		afterState.SetExist(true)

		// If a specific branch was requested and differs from the cloned default, update now.
		if desired.Branch != "" && desired.Branch != afterState.Branch {
			if _, err := r.UpdateRepo(ctx, repos.UpdateRepoRequest{
				Id:     created.Id,
				Branch: new(desired.Branch),
			}); err != nil {
				return desired, err
			}
			afterState.Branch = desired.Branch
		}
		return afterState, nil
	}

	// Repo already exists — update the branch if requested and different.
	logInfof(MsgUpdate, "Repo", "path="+desired.Path)
	afterState := current
	if desired.Branch != "" && desired.Branch != current.Branch {
		if _, err := r.UpdateRepo(ctx, repos.UpdateRepoRequest{
			Id:     new(current.ID),
			Branch: new(desired.Branch),
		}); err != nil {
			return desired, err
		}
		afterState.Branch = desired.Branch
	}
	return afterState, nil
}

// projectRepoCreate returns the state Set's create path would produce.
// id and head_commit_id are computed by the server and stay zero; when no
// branch is requested the repository default branch is unknown ahead of time.
func projectRepoCreate(desired *RepoState) RepoState {
	projected := RepoState{
		Path:     desired.Path,
		URL:      desired.URL,
		Provider: desired.Provider,
		Branch:   desired.Branch,
	}
	projected.SetExist(true)
	return projected
}

// projectRepoUpdate mirrors Set's update path: only the branch changes, and
// only when requested and different.
func projectRepoUpdate(desired, current *RepoState) RepoState {
	projected := *current
	if desired.Branch != "" && desired.Branch != current.Branch {
		projected.Branch = desired.Branch
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the repo.
func (h *RepoHandler) SetWhatIf(ctx context.Context, desired RepoState) (RepoState, error) {
	if err := requireFields(field{"path", desired.Path}); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	if !current.ShouldExist() {
		if err := requireFields(
			field{"url", desired.URL},
			field{"provider", desired.Provider},
		); err != nil {
			return desired, err
		}
		logInfof(MsgWhatIfCreate, "Repo", "path="+desired.Path)
		return projectRepoCreate(&desired), nil
	}

	logInfof(MsgWhatIfUpdate, "Repo", "path="+desired.Path)
	return projectRepoUpdate(&desired, &current), nil
}

func (h *RepoHandler) Delete(ctx context.Context, in RepoState) error {
	if err := requireFields(field{"path", in.Path}); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil
	}

	r, err := workspaceClient(ctx, repos.NewClient)
	if err != nil {
		return err
	}

	logDebugf(MsgDelete, "Repo", "path="+in.Path)
	_, err = r.DeleteRepo(ctx, repos.DeleteRepoRequest{Id: new(current.ID)})
	return err
}

// DeleteWhatIf reports what Delete would do without removing the repo.
func (h *RepoHandler) DeleteWhatIf(ctx context.Context, in RepoState) ([]string, error) {
	if err := requireFields(field{"path", in.Path}); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	return whatIfDelete(current.ShouldExist(), "Repo", "path="+in.Path), nil
}

// repoResponseToState converts a Repos API GetRepoResponse to RepoState. Used
// by Export, which enriches workspace REPO objects with their Git metadata.
func repoResponseToState(r *repos.GetRepoResponse) RepoState {
	state := RepoState{
		ID:           deref(r.Id),
		Path:         deref(r.Path),
		URL:          deref(r.Url),
		Provider:     deref(r.Provider),
		Branch:       deref(r.Branch),
		HeadCommitID: deref(r.HeadCommitId),
	}
	state.SetExist(true)
	return state
}

func (h *RepoHandler) Export(ctx context.Context, _ RepoState) ([]RepoState, error) {
	c, err := newRepoClients(ctx)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "Repo")
	var all []RepoState
	var walk func(path string, root bool) error
	walk = func(path string, root bool) error {
		resp, err := c.files.List(ctx, workspacefiles.ListRequest{Path: new(path)})
		if err != nil {
			if root {
				// Nothing can be exported when the tree itself cannot be listed.
				return fmt.Errorf("failed to list workspace path %q: %w", path, err)
			}
			// A folder removed since its parent was listed is simply gone;
			// any other failure (for example a folder the caller may not
			// read) leaves the export incomplete and is worth a warning.
			if !isNotFound(err) {
				logWarnf(MsgExportSkipped, "Repo", "path="+path, err.Error())
			}
			return nil
		}
		for i := range resp.Objects {
			obj := &resp.Objects[i]
			objPath := deref(obj.Path)
			switch obj.ObjectType {
			case workspacefiles.ObjectType_Repo:
				info, err := c.repos.GetRepo(ctx, repos.GetRepoRequest{Id: obj.ObjectId})
				if err != nil {
					if !isNotFound(err) {
						logWarnf(MsgExportSkipped, "Repo", "path="+objPath, err.Error())
					}
					continue
				}
				state := repoResponseToState(info)
				// Use the path from the workspace tree walk; the Repos API may
				// report the canonical /Workspace-prefixed alias instead.
				state.Path = objPath
				all = append(all, state)
			case workspacefiles.ObjectType_Directory:
				// Git folders outside /Repos are listed as directories; the
				// Repos API tells them apart from plain folders.
				info, err := c.repos.GetRepo(ctx, repos.GetRepoRequest{Id: obj.ObjectId})
				if err == nil {
					state := repoResponseToState(info)
					state.Path = objPath
					all = append(all, state)
					continue
				}
				if !notARepo(err) {
					// The probe could not tell whether this is a Git folder.
					// Walk into it anyway, but say that it may be missing.
					logWarnf(MsgExportSkipped, "Repo", "path="+objPath, err.Error())
				}
				if err := walk(objPath, false); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := walk("/", true); err != nil {
		return nil, err
	}
	return all, nil
}
