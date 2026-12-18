package controller

import (
	"net/http"
	"os"
	"slices"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"

	"github.com/gin-gonic/gin"
)

func ListSystemInstances(c *gin.Context) {
	instances, err := model.ListSystemInstances()
	if err != nil {
		common.ApiError(c, err)
		return
	}

	now := common.GetTimestamp()
	responses := make([]model.SystemInstanceResponse, 0, len(instances))
	for _, instance := range instances {
		responses = append(responses, instance.ToResponse(now))
	}

	c.JSON(http.StatusOK, gin.H{
		"success": true,
		"message": "",
		"data":    responses,
	})
}

// ListSystemNodeOptions includes independent satellites without presenting
// their configured identity as a live system-instance heartbeat.
func ListSystemNodeOptions(c *gin.Context) {
	instances, err := model.ListSystemInstances()
	if err != nil {
		common.ApiError(c, err)
		return
	}
	nodes := make([]string, 0, len(instances)+1)
	nodes = append(nodes, common.NodeName)
	for _, instance := range instances {
		var info struct {
			Node common.NodeIdentity `json:"node"`
		}
		if common.UnmarshalJsonStr(instance.Info, &info) == nil && strings.TrimSpace(info.Node.Name) != "" {
			nodes = append(nodes, info.Node.Name)
		} else {
			nodes = append(nodes, instance.NodeName)
		}
	}
	var peers map[string]string
	if common.UnmarshalJsonStr(os.Getenv("SATELLITE_SYNC_NODES"), &peers) == nil {
		for node := range peers {
			nodes = append(nodes, node)
		}
	}
	for i := range nodes {
		nodes[i] = strings.TrimSpace(nodes[i])
	}
	slices.Sort(nodes)
	nodes = slices.Compact(nodes)
	if len(nodes) > 0 && nodes[0] == "" {
		nodes = nodes[1:]
	}
	common.ApiSuccess(c, nodes)
}

// GetNodeSync answers whether each node runs the latest revision of every
// sync topic.
func GetNodeSync(c *gin.Context) {
	status, err := service.GetNodeSyncStatus()
	if err != nil {
		common.ApiError(c, err)
		return
	}
	common.ApiSuccess(c, status)
}

func DeleteStaleSystemInstances(c *gin.Context) {
	deletedCount, err := model.DeleteStaleSystemInstances(common.GetTimestamp())
	if err != nil {
		common.ApiError(c, err)
		return
	}

	common.ApiSuccess(c, gin.H{
		"deleted_count": deletedCount,
	})
}

func DeleteStaleSystemInstance(c *gin.Context) {
	// Gin decodes the path before routing. Strip only the catch-all separator
	// so the empty lane in node/component//instance remains part of the key.
	nodeName := strings.TrimPrefix(c.Param("node_name"), "/")
	if strings.TrimSpace(nodeName) == "" {
		common.ApiErrorMsg(c, "node name is required")
		return
	}

	deleted, err := model.DeleteStaleSystemInstance(nodeName, common.GetTimestamp())
	if err != nil {
		common.ApiError(c, err)
		return
	}
	if !deleted {
		common.ApiErrorMsg(c, "instance is not stale or no longer exists")
		return
	}

	common.ApiSuccess(c, gin.H{
		"deleted_count": 1,
	})
}
