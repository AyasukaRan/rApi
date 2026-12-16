package common

import (
	"fmt"
	"os"
)

const (
	ComponentAll        = "all"
	ComponentGateway    = "gateway"
	ComponentManagement = "management"
	ComponentSync       = "sync"
	ComponentTrace      = "trace"
	ComponentJobs       = "jobs"
	ComponentMigrate    = "migrate"
)

// AppComponent selects this process's responsibilities, independently of its node topology.
var AppComponent = ComponentAll

// SatelliteReceiverOnly leaves synchronization ingress active without taking
// ownership of the primary's maintenance or satellite delivery workers.
var SatelliteReceiverOnly bool

func InitAppComponent() error {
	component := os.Getenv("APP_COMPONENT")
	if component == "" {
		component = ComponentAll
	}
	switch component {
	case ComponentAll, ComponentGateway, ComponentManagement, ComponentSync, ComponentTrace, ComponentJobs, ComponentMigrate:
	default:
		return fmt.Errorf("unsupported APP_COMPONENT %q", component)
	}

	receiver := os.Getenv("SATELLITE_RECEIVER_ONLY")
	if receiver != "" && receiver != "false" && receiver != "true" {
		return fmt.Errorf("SATELLITE_RECEIVER_ONLY must be true or false")
	}
	if receiver == "true" && (IsSatellite() || component != ComponentSync && component != ComponentTrace) {
		return fmt.Errorf("SATELLITE_RECEIVER_ONLY requires a non-satellite sync or trace component")
	}
	AppComponent = component
	SatelliteReceiverOnly = receiver == "true"
	return nil
}

func ComponentEnabled(component string) bool {
	return AppComponent == ComponentAll || AppComponent == component
}
