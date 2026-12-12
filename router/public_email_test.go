package router

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPublicEmailRoutesArePaused(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	SetApiRouter(engine)

	for _, test := range []struct {
		name   string
		target string
	}{
		{name: "verification_without_email", target: "/api/verification"},
		{name: "verification_with_email", target: "/api/verification?email=recipient%40example.com"},
		{name: "password_reset_without_email", target: "/api/reset_password"},
		{name: "password_reset_with_email", target: "/api/reset_password?email=recipient%40example.com"},
	} {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, test.target, nil))

			require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
			assert.Contains(t, recorder.Header().Get("Cache-Control"), "no-store")
			var response map[string]any
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			assert.Equal(t, false, response["success"])
			assert.Equal(t, "PUBLIC_EMAIL_PAUSED", response["code"])
		})
	}
}
