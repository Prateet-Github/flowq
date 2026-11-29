package job

import (
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

type Priority string

const (
	PriorityHigh   Priority = "high"
	PriorityMedium Priority = "medium"
	PriorityLow    Priority = "low"
)

type Job struct {
	ID         string        `json:"id"`
	Type       string        `json:"type"`
	Payload    []byte        `json:"payload"`
	Queue      string        `json:"queue"`
	Priority   Priority      `json:"priority"`
	MaxRetry   int           `json:"max_retry"`
	Attempts   int           `json:"attempts"`
	Timeout    time.Duration `json:"timeout"`
	LeaseToken string        `json:"lease_token,omitempty"`
}

func NewJob(jobType string, payload []byte) *Job {
	return &Job{
		ID:       uuid.NewString(),
		Type:     jobType,
		Payload:  payload,
		Queue:    "default",
		Priority: PriorityMedium,
		MaxRetry: 3,
		Attempts: 0,
		Timeout:  30 * time.Second,
	}
}

func (j *Job) Validate() error {
	if j == nil {
		return errors.New("job cannot be nil")
	}

	if strings.TrimSpace(j.ID) == "" {
		return errors.New("job ID cannot be empty")
	}

	if strings.TrimSpace(j.Type) == "" {
		return errors.New("job type cannot be empty")
	}

	if strings.TrimSpace(j.Queue) == "" {
		return errors.New("job queue cannot be empty")
	}

	switch j.Priority {
	case PriorityHigh, PriorityMedium, PriorityLow:
	default:
		return errors.New("invalid job priority")
	}

	return nil
}
