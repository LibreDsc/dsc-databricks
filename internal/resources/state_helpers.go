package resources

import "strings"

// existenceDiff settles the _exist half of a custom Test. desiredExists is
// desired.ShouldExist() and actualExists is actual.ShouldExist().
//
// When decided is true the returned slice is the complete list of differing
// properties and the caller must not compare anything else:
//
//   - desired absent, actually absent: in the desired state (empty list);
//   - desired absent, actually present: "_exist" differs;
//   - desired present, actually absent: "_exist" differs.
//
// When decided is false the instance exists and should exist, so the caller
// goes on to compare the remaining properties.
//
// dsc.CompareStates skips canonical (underscore-prefixed) properties, so a
// custom Test has to report existence drift itself.
func existenceDiff(desiredExists, actualExists bool) (differing []string, decided bool) {
	switch {
	case desiredExists && actualExists:
		return nil, false
	case !desiredExists && !actualExists:
		return nil, true
	default:
		return []string{"_exist"}, true
	}
}

// whatIfDelete logs the prediction of a delete and returns it in the form
// DeleteWhatIf hands to the engine: one message when the instance exists,
// none when the delete would be a no-op. kind is the resource name and key
// identifies the instance, for example "scope=demo".
func whatIfDelete(exists bool, kind, key string) []string {
	if !exists {
		logDebugf(MsgWhatIfDeleteAbsent, kind, key)
		return nil
	}
	logInfof(MsgWhatIfDelete, kind, key)
	return []string{localize(MsgWhatIfDelete, kind, key)}
}

// joinNonEmpty joins the non-empty parts with sep. It builds the names of
// exported instances from identifying properties.
func joinNonEmpty(sep string, parts ...string) string {
	kept := make([]string, 0, len(parts))
	for _, part := range parts {
		if part != "" {
			kept = append(kept, part)
		}
	}
	return strings.Join(kept, sep)
}
