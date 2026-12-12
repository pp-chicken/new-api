package controller

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	"github.com/gin-gonic/gin"
)

// 目录来自 OpenAI Codex（Apache-2.0），保留原始模型能力与指令。
// 来源：openai/codex@29091c7234b0e58d4e5474841dd69474d6116ce0
// 文件：codex-rs/models-manager/models.json；许可见 THIRD-PARTY-LICENSES.md。
// 更新时应替换整个快照并运行模型目录测试，不能只按模型名称猜测能力。
//
//go:embed codex_models.json
var codexModelsJSON []byte

type codexCatalogEntry struct {
	slug string
	data json.RawMessage
}

var loadCodexModelCatalog = sync.OnceValues(func() ([]codexCatalogEntry, error) {
	var catalog struct {
		Models []map[string]json.RawMessage `json:"models"`
	}
	if err := common.Unmarshal(codexModelsJSON, &catalog); err != nil {
		return nil, err
	}
	entries := make([]codexCatalogEntry, 0, len(catalog.Models))
	for _, fields := range catalog.Models {
		var slug string
		if err := common.Unmarshal(fields["slug"], &slug); err != nil {
			return nil, err
		}
		var messages struct {
			InstructionsTemplate string `json:"instructions_template"`
		}
		if err := common.Unmarshal(fields["model_messages"], &messages); err != nil {
			return nil, err
		}
		if slug == "" || messages.InstructionsTemplate == "" {
			return nil, fmt.Errorf("invalid Codex catalog entry: %q", slug)
		}
		// 旧版客户端仍要求此字段；新客户端读取 model_messages。
		instructions, err := common.Marshal(messages.InstructionsTemplate)
		if err != nil {
			return nil, err
		}
		fields["base_instructions"] = instructions
		// 目录通过标准 Responses HTTP 接口使用，不能宣告专用后端传输能力。
		fields["prefer_websockets"] = json.RawMessage("false")
		fields["use_responses_lite"] = json.RawMessage("false")
		fields["supports_reasoning_effort_updates"] = json.RawMessage("false")
		data, err := common.Marshal(fields)
		if err != nil {
			return nil, err
		}
		entries = append(entries, codexCatalogEntry{slug: slug, data: data})
	}
	// 上游快照尚未收录时，使用保守的自定义配置，避免声明未经确认的能力。
	const astra = "gpt-6.3-astra"
	if !slices.ContainsFunc(entries, func(entry codexCatalogEntry) bool { return entry.slug == astra }) {
		fields := customCodexModel(astra, "适用于复杂编程、视觉设计、研究和专业工作的推理模型。")
		fields["display_name"] = "GPT-6.3-Astra"
		data, err := common.Marshal(fields)
		if err != nil {
			return nil, err
		}
		entries = append(entries, codexCatalogEntry{slug: astra, data: data})
	}
	return entries, nil
})

// GetCodexModelListing 返回模型配置的有效开关值，包括匹配规则及内置目录默认值。
func GetCodexModelListing(c *gin.Context) {
	name := c.Query("model_name")
	if name == "" {
		common.ApiErrorT(c, "Model name cannot be empty")
		return
	}
	overrides, err := model.GetCodexModelOverrides([]string{name})
	if err != nil {
		common.ApiError(c, err)
		return
	}
	if policy := overrides[name]; policy != nil {
		common.ApiSuccess(c, *policy.CodexListed)
		return
	}
	catalog, err := loadCodexModelCatalog()
	if err != nil {
		common.ApiError(c, err)
		return
	}
	common.ApiSuccess(c, slices.ContainsFunc(catalog, func(entry codexCatalogEntry) bool { return entry.slug == name }))
}

// 自定义条目只声明文本输入。上下文窗口、推理档位及专用传输能力需要模型自身提供。
func customCodexModel(name, description string) gin.H {
	const instructions = "You are a coding assistant working with the user in their workspace."
	return gin.H{
		"slug":                                 name,
		"display_name":                         name,
		"description":                          description,
		"visibility":                           "list",
		"supported_in_api":                     true,
		"priority":                             99,
		"base_instructions":                    instructions,
		"model_messages":                       gin.H{"instructions_template": instructions},
		"shell_type":                           "shell_command",
		"truncation_policy":                    gin.H{"mode": "bytes", "limit": 10000},
		"input_modalities":                     []string{"text"},
		"context_window":                       nil,
		"supported_reasoning_levels":           []string{},
		"default_reasoning_level":              nil,
		"supports_reasoning_summaries":         false,
		"supports_reasoning_summary_parameter": false,
		"support_verbosity":                    false,
		"default_verbosity":                    nil,
		"experimental_supported_tools":         []string{},
		"supports_parallel_tool_calls":         false,
		"apply_patch_tool_type":                nil,
		"upgrade":                              nil,
		"availability_nux":                     nil,
		"prefer_websockets":                    false,
		"use_responses_lite":                   false,
		"supports_reasoning_effort_updates":    false,
	}
}

// ListCodexModels 将目录开关应用于当前令牌可见的模型。
func ListCodexModels(c *gin.Context) {
	modelNames, _, err := getVisibleModelNames(c)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": gin.H{"message": i18n.T(c, i18n.MsgDatabaseError), "type": "server_error"}})
		return
	}
	catalog, err := loadCodexModelCatalog()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": gin.H{"message": i18n.T(c, i18n.MsgModelCatalogUnavailable), "type": "server_error"}})
		return
	}
	overrides, err := model.GetCodexModelOverrides(modelNames)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": gin.H{"message": i18n.T(c, i18n.MsgDatabaseError), "type": "server_error"}})
		return
	}
	visible := make(map[string]bool, len(modelNames))
	for _, name := range modelNames {
		visible[name] = true
	}
	models := make([]any, 0, len(modelNames))
	for _, entry := range catalog {
		policy := overrides[entry.slug]
		if visible[entry.slug] && (policy == nil || *policy.CodexListed) {
			models = append(models, entry.data)
		}
		delete(visible, entry.slug)
	}
	// 内置条目保留上游顺序，同优先级的自定义模型按名称稳定排序。
	for _, name := range slices.Sorted(maps.Keys(visible)) {
		if policy := overrides[name]; policy != nil && *policy.CodexListed {
			models = append(models, customCodexModel(name, policy.Description))
		}
	}
	c.JSON(http.StatusOK, gin.H{"models": models})
}
