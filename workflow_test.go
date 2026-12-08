package repave

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
)

func TestHealthFailureRollsBack(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.RegisterActivity(CI)
	env.RegisterActivity(CD)
	env.RegisterActivity(Notify)

	env.OnActivity(CI, mock.Anything, mock.Anything, "orders").Return(nil)
	env.OnActivity(CD, mock.Anything, "health", "orders").Return(errors.New("unhealthy"))
	env.OnActivity(CD, mock.Anything, mock.Anything, "orders").Return(nil)
	env.OnActivity(Notify, mock.Anything, "notify", "orders").Return(nil)

	env.ExecuteWorkflow(RepaveWorkflow, "orders")

	var status string
	if err := env.GetWorkflowResult(&status); err != nil {
		t.Fatal(err)
	}
	if status != "failed at health, rolled back" {
		t.Fatal(status)
	}
}
