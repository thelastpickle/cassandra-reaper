package core

import (
	"errors"
	"testing"
)

func TestReaperError_Message(t *testing.T) {
	if NewReaperError("boom").Error() != "boom" {
		t.Fail()
	}
}

func TestReaperError_WrapUsesCauseMessage(t *testing.T) {
	if WrapReaperError(errors.New("io")).Error() != "io" {
		t.Fail()
	}
}

func TestReaperError_Unwrap(t *testing.T) {
	cause := errors.New("io")
	var err error = NewReaperErrorWithCause("ctx", cause)
	if !errors.Is(err, cause) {
		t.Error("Is")
	}
	var re *ReaperError
	if !errors.As(err, &re) || re.Message != "ctx" {
		t.Error("As")
	}
}
