package bamboo

import (
	"context"
	"fmt"
	"strings"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"github.com/VerdorAI/VerdorDaemon/internal/platformai"
)

// resolveTarget 只接受完整或可唯一还原的绑定。目录中的模型 ID 是不透明值，不能按 / 拆分。
func resolveTarget(ctx context.Context, mgr contracts.ConfigManager, provider, model string) (*platformai.ResolvedModelTarget, error) {
	provider, model = strings.TrimSpace(provider), strings.TrimSpace(model)
	if left, right, ok := strings.Cut(model, "::"); ok {
		left, right = strings.TrimSpace(left), strings.TrimSpace(right)
		if left == "" || right == "" || (provider != "" && provider != left) {
			return nil, fmt.Errorf("%w: invalid bamboo model selection", contracts.ErrInvalidArgument)
		}
		provider, model = left, right
	}
	if mgr == nil || (provider == "" && model == "") {
		return nil, fmt.Errorf("%w: select a bamboo model", contracts.ErrPreconditionFailed)
	}
	if provider == "" || model == "" {
		catalog, err := mgr.Models(ctx)
		if err != nil {
			return nil, err
		}
		var pid, mid string
		if catalog != nil {
			for id, p := range catalog.Providers {
				if provider != "" && provider != id {
					continue
				}
				for _, m := range p.Models {
					if model != "" && model != m.ID {
						continue
					}
					if pid != "" {
						return nil, fmt.Errorf("%w: ambiguous bamboo model; specify provider and model", contracts.ErrInvalidArgument)
					}
					pid, mid = id, m.ID
				}
			}
		}
		if strings.TrimSpace(pid) == "" || strings.TrimSpace(mid) == "" {
			return nil, fmt.Errorf("%w: bamboo model not configured", contracts.ErrPreconditionFailed)
		}
		provider, model = pid, mid
	}
	// 仅传完整二元组，禁止平台层按默认值或列表首项兜底。
	target, err := platformai.ResolveModelTarget(ctx, mgr, provider, model)
	if err != nil {
		return nil, err
	}
	if target.Model == nil {
		return nil, fmt.Errorf("%w: model %q not configured for %q", contracts.ErrPreconditionFailed, model, provider)
	}
	if !target.Provider.AuthOptional && (target.Auth == nil || (strings.TrimSpace(target.Auth.Key) == "" && strings.TrimSpace(target.Auth.Access) == "")) {
		return nil, fmt.Errorf("%w: no credentials for %q", contracts.ErrPreconditionFailed, provider)
	}
	return target, nil
}
