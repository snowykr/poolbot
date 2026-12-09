package bot

import (
	stdErrors "errors"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"

	disgorest "github.com/disgoorg/disgo/rest"
)

type discordAPIErrorInfo struct {
	statusCode    int
	hasStatusCode bool
	apiCode       int
	hasAPICode    bool
	retryAfter    time.Duration
	hasRetryAfter bool
}

func classifyDiscordAPIError(err error) discordAPIErrorInfo {
	apiErr := unwrapDiscordAPIError(err)
	if apiErr == nil {
		return discordAPIErrorInfo{}
	}

	info := discordAPIErrorInfo{}
	if apiErr.response != nil {
		info.statusCode = apiErr.response.StatusCode
		info.hasStatusCode = true
		if apiErr.response.StatusCode == http.StatusTooManyRequests {
			for _, key := range []string{"Retry-After", "X-RateLimit-Reset-After"} {
				value := strings.TrimSpace(apiErr.response.Header.Get(key))
				if value == "" {
					continue
				}
				seconds, err := strconv.ParseFloat(value, 64)
				if err != nil {
					continue
				}
				delay := time.Duration(seconds * float64(time.Second))
				if delay <= 0 {
					continue
				}
				info.retryAfter = delay
				info.hasRetryAfter = true
				break
			}
		}
	}
	if apiErr.apiCode != 0 {
		info.apiCode = apiErr.apiCode
		info.hasAPICode = true
	}
	return info
}

type discordAPIErrorFields struct {
	response *http.Response
	apiCode  int
}

func unwrapDiscordAPIError(err error) *discordAPIErrorFields {
	for err != nil {
		if apiErr := discordAPIErrorFieldsFromValue(reflect.ValueOf(err)); apiErr != nil {
			return apiErr
		}
		err = stdErrors.Unwrap(err)
	}
	return nil
}

func discordAPIErrorFieldsFromValue(value reflect.Value) *discordAPIErrorFields {
	if !value.IsValid() {
		return nil
	}
	for value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface {
		if value.IsNil() {
			return nil
		}
		value = value.Elem()
	}
	if value.Kind() != reflect.Struct {
		return nil
	}

	response, hasResponseField := httpResponseField(value.FieldByName("Response"))
	apiCode, hasTopLevelCodeField := discordAPICodeField(value.FieldByName("Code"))
	messageCode, hasMessageField := discordAPIMessageCodeField(value.FieldByName("Message"))
	if !hasTopLevelCodeField || apiCode == 0 {
		apiCode = messageCode
	}
	if !hasResponseField && !hasTopLevelCodeField && !hasMessageField {
		return nil
	}
	return &discordAPIErrorFields{response: response, apiCode: apiCode}
}

func httpResponseField(value reflect.Value) (*http.Response, bool) {
	if !value.IsValid() {
		return nil, false
	}
	if value.CanInterface() {
		if response, ok := value.Interface().(*http.Response); ok {
			return response, true
		}
	}
	return nil, false
}

func discordAPIMessageCodeField(value reflect.Value) (int, bool) {
	if !value.IsValid() {
		return 0, false
	}
	for value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface {
		if value.IsNil() {
			return 0, true
		}
		value = value.Elem()
	}
	if value.Kind() != reflect.Struct {
		return 0, false
	}
	return discordAPICodeField(value.FieldByName("Code"))
}

func discordAPICodeField(value reflect.Value) (int, bool) {
	if !value.IsValid() {
		return 0, false
	}
	switch value.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return int(value.Int()), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return int(value.Uint()), true
	default:
		return 0, false
	}
}

func (i discordAPIErrorInfo) hasCode(codes ...int) bool {
	if !i.hasAPICode {
		return false
	}
	for _, code := range codes {
		if i.apiCode == code {
			return true
		}
	}
	return false
}

func (i discordAPIErrorInfo) statusCodeIs(statusCode int) bool {
	return i.hasStatusCode && i.statusCode == statusCode
}

func (i discordAPIErrorInfo) statusCodeAtLeast(statusCode int) bool {
	return i.hasStatusCode && i.statusCode >= statusCode
}

// Only explicit interaction/webhook rejections or a missing edit target prove non-delivery.
func discordInteractionResponseUndeliverable(err error, editsOriginalResponse bool) bool {
	var restErr *disgorest.Error
	if !stdErrors.As(err, &restErr) || restErr == nil || restErr.Response == nil {
		return false
	}
	switch restErr.Code {
	case disgorest.JSONErrorCodeUnknownInteraction, disgorest.JSONErrorCodeUnknownWebhook:
		return restErr.Response.StatusCode == http.StatusNotFound
	case disgorest.JSONErrorCodeUnknownMessage:
		return editsOriginalResponse && restErr.Response.StatusCode == http.StatusNotFound
	case disgorest.JSONErrorCodeInvalidWebhookToken:
		return restErr.Response.StatusCode == http.StatusUnauthorized
	default:
		return false
	}
}

type discordRequestFailure int

const (
	discordRequestFailureRetryable discordRequestFailure = iota
	discordRequestFailureMessageGone
	discordRequestFailureChannelGone
	discordRequestFailureAccessDenied
	discordRequestFailureRejected
)

func classifyDiscordRequestFailure(err error) discordRequestFailure {
	info := classifyDiscordAPIError(err)
	switch {
	case info.hasCode(discordErrCodeUnknownMessage):
		return discordRequestFailureMessageGone
	case info.hasCode(discordErrCodeUnknownChannel):
		return discordRequestFailureChannelGone
	case info.hasCode(discordErrCodeMissingAccess, discordErrCodeMissingPermissions):
		return discordRequestFailureAccessDenied
	case !info.hasStatusCode:
		return discordRequestFailureRetryable
	case info.statusCodeIs(http.StatusTooManyRequests), info.statusCodeIs(http.StatusRequestTimeout), info.statusCodeAtLeast(http.StatusInternalServerError):
		return discordRequestFailureRetryable
	case !info.hasAPICode && info.statusCodeIs(http.StatusNotFound):
		return discordRequestFailureChannelGone
	case !info.hasAPICode && info.statusCodeIs(http.StatusForbidden):
		return discordRequestFailureAccessDenied
	case info.statusCodeAtLeast(http.StatusBadRequest):
		return discordRequestFailureRejected
	default:
		return discordRequestFailureRetryable
	}
}

func (f discordRequestFailure) channelUnusable() bool {
	return f == discordRequestFailureChannelGone || f == discordRequestFailureAccessDenied
}
