package repave

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// CallStep makes one HTTP call to a fake system.
func CallStep(ctx context.Context, step, app string) error {
	u := "http://localhost:9000/" + step + "?app=" + url.QueryEscape(app)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, nil)
	if err != nil {
		return err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %s", step, res.Status)
	}
	return nil
}

// One activity per kind of work.
func CI(ctx context.Context, step, app string) error     { return CallStep(ctx, step, app) }
func CD(ctx context.Context, step, app string) error     { return CallStep(ctx, step, app) }
func Notify(ctx context.Context, step, app string) error { return CallStep(ctx, step, app) }

func RepaveWorkflow(ctx workflow.Context, app string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	})
	run := func(activity any, step string) error {
		return workflow.ExecuteActivity(ctx, activity, step, app).Get(ctx, nil)
	}
	finish := func(status string) (string, error) {
		return status, run(Notify, "notify")
	}

	// CI gates: nothing in production has changed yet.
	for _, step := range []string{"build", "scan"} {
		if err := run(CI, step); err != nil {
			return finish("failed at " + step)
		}
	}
	if err := run(CD, "change-open"); err != nil {
		return finish("failed at change-open")
	}

	status := "success"
	for _, step := range []string{"deploy", "health"} {
		if err := run(CD, step); err != nil {
			status = "failed at " + step + ", rolled back"
			if err := run(CD, "rollback"); err != nil {
				return "rollback failed", err
			}
			break
		}
	}
	if err := run(CD, "change-close"); err != nil {
		return status + ", change request still open", err
	}
	return finish(status)
}
