package resources

import (
	"context"
	"fmt"

	dsc "github.com/LibreDsc/dsc-go-rdk"
	"github.com/databricks/sdk-go/uc/catalogs/v1"
	"github.com/databricks/sdk-go/uc/schemas/v1"
	"github.com/databricks/sdk-go/uc/volumes/v1"
)

// VolumeState represents the full state of a Unity Catalog volume.
type VolumeState struct {
	dsc.ExistProperty
	Name            string `json:"name" description:"Name of the volume, relative to its parent schema."`
	CatalogName     string `json:"catalog_name" description:"Name of the parent catalog."`
	SchemaName      string `json:"schema_name" description:"Name of the parent schema."`
	FullName        string `json:"full_name,omitempty" description:"Full name of the volume in the form catalog_name.schema_name.volume_name. (read-only)" dsc:"readOnly"`
	VolumeType      string `json:"volume_type,omitempty" description:"The type of the volume: MANAGED or EXTERNAL. Required when creating. (create-only)" enum:"MANAGED,EXTERNAL" dsc:"openEnum"`
	StorageLocation string `json:"storage_location,omitempty" description:"Storage location of the volume. Required when creating an EXTERNAL volume; computed by the server for MANAGED volumes. (create-only)"`
	Comment         string `json:"comment,omitempty" description:"User-provided free-form text description."`
	Owner           string `json:"owner,omitempty" description:"Username of the current owner of the volume."`
	VolumeID        string `json:"volume_id,omitempty" description:"Unique identifier of the volume. (read-only)" dsc:"readOnly"`
	MetastoreID     string `json:"metastore_id,omitempty" description:"Unique identifier of the parent metastore. (read-only)" dsc:"readOnly"`
}

// ExportName names an exported volume by its three-level name,
// catalog.schema.volume.
func (s VolumeState) ExportName() string {
	return joinNonEmpty(".", s.CatalogName, s.SchemaName, s.Name)
}

// volumeFullName returns the three-level identifier catalog.schema.volume.
func volumeFullName(catalogName, schemaName, name string) string {
	return catalogName + "." + schemaName + "." + name
}

func volumeConfig() dsc.ResourceConfig {
	return dsc.ResourceConfig{
		Type:         "LibreDsc.Databricks/Volume",
		Version:      resourceVersion(),
		Description:  "Manage Unity Catalog volumes in a Databricks workspace.",
		Tags:         []string{"databricks", "volume", "unitycatalog"},
		SetReturn:    dsc.SetReturnStateAndDiff,
		ExportFilter: dsc.ExportFilterEngine,
		ExitCodes:    databricksExitCodes(),
		SchemaOptions: dsc.SchemaOptions{
			SchemaDescription:         "Schema for managing Unity Catalog volumes.",
			AllowAdditionalProperties: true,
		},
	}
}

// VolumeHandler handles Volume resource operations.
type VolumeHandler struct{}

func volumeInfoToState(v *volumes.VolumeInfo) VolumeState {
	state := VolumeState{
		Name:            deref(v.Name),
		CatalogName:     deref(v.CatalogName),
		SchemaName:      deref(v.SchemaName),
		FullName:        deref(v.FullName),
		VolumeType:      string(v.VolumeType),
		StorageLocation: deref(v.StorageLocation),
		Comment:         deref(v.Comment),
		Owner:           deref(v.Owner),
		VolumeID:        deref(v.VolumeId),
		MetastoreID:     deref(v.MetastoreId),
	}
	state.SetExist(true)
	return state
}

func (h *VolumeHandler) Get(ctx context.Context, in VolumeState) (VolumeState, error) {
	if err := requireFields(
		field{"name", in.Name},
		field{"catalog_name", in.CatalogName},
		field{"schema_name", in.SchemaName},
	); err != nil {
		return in, err
	}

	w, err := workspaceClient(ctx, volumes.NewClient)
	if err != nil {
		return in, err
	}

	fullName := volumeFullName(in.CatalogName, in.SchemaName, in.Name)
	logDebugf(MsgLookup, "Volume", "full_name="+fullName)
	v, err := w.GetVolume(ctx, volumes.GetVolumeRequest{FullNameArg: new(fullName)})
	if err != nil {
		// A missing parent catalog or schema is answered with a 404 as well,
		// so a volume below a parent that does not exist is simply absent.
		if isNotFound(err) {
			logInfof(MsgNotFound, "Volume", "full_name="+fullName)
			return dsc.NotFound(VolumeState{
				Name:        in.Name,
				CatalogName: in.CatalogName,
				SchemaName:  in.SchemaName,
			}, "Volume", "full_name="+fullName)
		}
		return in, fmt.Errorf("failed to get volume: %w", err)
	}

	return volumeInfoToState(v), nil
}

func (h *VolumeHandler) Set(ctx context.Context, desired VolumeState) (VolumeState, error) {
	if err := requireFields(
		field{"name", desired.Name},
		field{"catalog_name", desired.CatalogName},
		field{"schema_name", desired.SchemaName},
	); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	w, err := workspaceClient(ctx, volumes.NewClient)
	if err != nil {
		return desired, err
	}

	fullName := volumeFullName(desired.CatalogName, desired.SchemaName, desired.Name)
	if current.ShouldExist() {
		// Only comment and owner are updatable; volume_type and
		// storage_location are create-only and drift is not corrected.
		logInfof(MsgUpdate, "Volume", "full_name="+fullName)
		updated, err := w.UpdateVolume(ctx, volumes.UpdateVolumeRequest{
			FullNameArg: new(fullName),
			Comment:     optional(desired.Comment),
			Owner:       optional(desired.Owner),
		})
		if err != nil {
			return desired, fmt.Errorf("failed to update volume: %w", err)
		}
		return volumeInfoToState(updated), nil
	}

	if err := requireFields(field{"volume_type", desired.VolumeType}); err != nil {
		return desired, err
	}

	logInfof(MsgCreate, "Volume", "full_name="+fullName)
	if _, err := w.CreateVolume(ctx, volumes.CreateVolumeRequest{
		CatalogName:     new(desired.CatalogName),
		SchemaName:      new(desired.SchemaName),
		Name:            new(desired.Name),
		VolumeType:      volumes.VolumeType(desired.VolumeType),
		StorageLocation: optional(desired.StorageLocation),
		Comment:         optional(desired.Comment),
	}); err != nil {
		return desired, fmt.Errorf("failed to create volume: %w", err)
	}

	// Owner is not part of the create API; apply with a follow-up update.
	if desired.Owner != "" {
		if _, err := w.UpdateVolume(ctx, volumes.UpdateVolumeRequest{
			FullNameArg: new(fullName),
			Owner:       new(desired.Owner),
		}); err != nil {
			return desired, fmt.Errorf("failed to apply post-create volume settings: %w", err)
		}
	}

	return h.Get(ctx, desired)
}

// projectVolumeCreate returns the state Set's create path would produce.
// volume_id and metastore_id are computed by the server and stay empty, as
// does storage_location for MANAGED volumes (server-assigned); full_name is
// deterministic. Owner is applied by the chained post-create update.
func projectVolumeCreate(desired *VolumeState) VolumeState {
	projected := VolumeState{
		Name:            desired.Name,
		CatalogName:     desired.CatalogName,
		SchemaName:      desired.SchemaName,
		FullName:        volumeFullName(desired.CatalogName, desired.SchemaName, desired.Name),
		VolumeType:      desired.VolumeType,
		StorageLocation: desired.StorageLocation,
		Comment:         desired.Comment,
		Owner:           desired.Owner,
	}
	projected.SetExist(true)
	return projected
}

// projectVolumeUpdate mirrors the update request: only comment and owner are
// sent (omit-empty), everything else carries over from the current state.
func projectVolumeUpdate(desired, current *VolumeState) VolumeState {
	projected := *current
	if desired.Comment != "" {
		projected.Comment = desired.Comment
	}
	if desired.Owner != "" {
		projected.Owner = desired.Owner
	}
	projected.SetExist(true)
	return projected
}

// SetWhatIf predicts the state Set would produce without touching the volume.
func (h *VolumeHandler) SetWhatIf(ctx context.Context, desired VolumeState) (VolumeState, error) {
	if err := requireFields(
		field{"name", desired.Name},
		field{"catalog_name", desired.CatalogName},
		field{"schema_name", desired.SchemaName},
	); err != nil {
		return desired, err
	}

	current, err := h.Get(ctx, desired)
	if err != nil {
		return desired, err
	}

	fullName := volumeFullName(desired.CatalogName, desired.SchemaName, desired.Name)
	if current.ShouldExist() {
		logInfof(MsgWhatIfUpdate, "Volume", "full_name="+fullName)
		return projectVolumeUpdate(&desired, &current), nil
	}

	if err := requireFields(field{"volume_type", desired.VolumeType}); err != nil {
		return desired, err
	}
	logInfof(MsgWhatIfCreate, "Volume", "full_name="+fullName)
	return projectVolumeCreate(&desired), nil
}

func (h *VolumeHandler) Delete(ctx context.Context, in VolumeState) error {
	if err := requireFields(
		field{"name", in.Name},
		field{"catalog_name", in.CatalogName},
		field{"schema_name", in.SchemaName},
	); err != nil {
		return err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return err
	}
	if !current.ShouldExist() {
		return nil
	}

	w, err := workspaceClient(ctx, volumes.NewClient)
	if err != nil {
		return err
	}

	fullName := volumeFullName(in.CatalogName, in.SchemaName, in.Name)
	logDebugf(MsgDelete, "Volume", "full_name="+fullName)
	_, err = w.DeleteVolume(ctx, volumes.DeleteVolumeRequest{FullNameArg: new(fullName)})
	return err
}

// DeleteWhatIf predicts what Delete would do without touching the volume.
func (h *VolumeHandler) DeleteWhatIf(ctx context.Context, in VolumeState) ([]string, error) {
	if err := requireFields(
		field{"name", in.Name},
		field{"catalog_name", in.CatalogName},
		field{"schema_name", in.SchemaName},
	); err != nil {
		return nil, err
	}

	current, err := h.Get(ctx, in)
	if err != nil {
		return nil, err
	}
	fullName := volumeFullName(in.CatalogName, in.SchemaName, in.Name)
	return whatIfDelete(current.ShouldExist(), "Volume", "full_name="+fullName), nil
}

// Export walks catalog -> schema -> volume, which issues one list call per
// schema; on large metastores this is expensive. A catalog or schema that
// cannot be listed does not sink the export: one that disappeared meanwhile
// is skipped silently, any other failure is reported with a warning.
func (h *VolumeHandler) Export(ctx context.Context, _ VolumeState) ([]VolumeState, error) {
	c, err := workspaceClient(ctx, catalogs.NewClient)
	if err != nil {
		return nil, err
	}
	s, err := workspaceClient(ctx, schemas.NewClient)
	if err != nil {
		return nil, err
	}
	w, err := workspaceClient(ctx, volumes.NewClient)
	if err != nil {
		return nil, err
	}

	logDebugf(MsgListAll, "Volume")
	allCatalogs, err := collectAll(c.ListCatalogsIter(ctx, catalogs.ListCatalogsRequest{}))
	if err != nil {
		return nil, fmt.Errorf("failed to list catalogs: %w", err)
	}

	var all []VolumeState
	for _, cat := range allCatalogs {
		catalogName := deref(cat.Name)
		schemaList, err := collectAll(s.ListSchemasIter(ctx, schemas.ListSchemasRequest{CatalogName: new(catalogName)}))
		if err != nil {
			if !isNotFound(err) {
				logWarnf(MsgExportSkipped, "Volume", "catalog="+catalogName, err.Error())
			}
			continue
		}
		for _, sch := range schemaList {
			volumeList, err := collectAll(w.ListVolumesIter(ctx, volumes.ListVolumesRequest{
				CatalogName: sch.CatalogName,
				SchemaName:  sch.Name,
			}))
			if err != nil {
				if !isNotFound(err) {
					logWarnf(MsgExportSkipped, "Volume", "schema="+deref(sch.FullName), err.Error())
				}
				continue
			}
			for _, v := range volumeList {
				all = append(all, volumeInfoToState(v))
			}
		}
	}

	return all, nil
}
