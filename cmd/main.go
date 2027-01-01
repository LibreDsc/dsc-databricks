// Package main is the entry point for the dsc-databricks executable.
package main

import (
	"github.com/LibreDsc/dsc-databricks/internal/resources"
	dsc "github.com/LibreDsc/dsc-go-rdk"
)

func main() {
	newManager().Main()
}

// newManager creates the host with every resource registered. It sets no
// author: DSC engines before 3.4.0-preview.5 do not know that manifest field
// and skip every manifest that has it.
func newManager() *dsc.Manager {
	m := dsc.NewManager("dsc-databricks",
		dsc.WithDescription("Microsoft DSC v3 resources for Databricks"))
	resources.RegisterAll(m)
	return m
}
