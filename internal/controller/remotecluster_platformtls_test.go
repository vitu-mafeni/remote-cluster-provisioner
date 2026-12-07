package controller

import (
	"testing"

	infrav1 "dcn.ssu.ac.kr/infra/api/v1"
)

func TestPlatformTLSDue(t *testing.T) {
	c := func(ip, nginxIP, stamp string) *infrav1.RemoteCluster {
		cl := &infrav1.RemoteCluster{}
		cl.Spec.UserFacingIP = ip
		cl.Annotations = map[string]string{}
		if nginxIP != "" {
			cl.Annotations[annotationNginxUserFacingIP] = nginxIP
		}
		if stamp != "" {
			cl.Annotations[annotationPlatformTLS] = stamp
		}
		return cl
	}
	for _, tc := range []struct {
		name string
		cl   *infrav1.RemoteCluster
		want bool
	}{
		{"no user-facing IP", c("", "", ""), false},
		{"proxy not installed for this IP yet", c("203.0.113.10", "203.0.113.9", ""), false},
		{"existing cluster, never ran", c("203.0.113.10", "203.0.113.10", ""), true},
		{"done for this IP", c("203.0.113.10", "203.0.113.10", platformTLSVersion+"/203.0.113.10"), false},
		{"done for an older IP", c("203.0.113.10", "203.0.113.10", platformTLSVersion+"/203.0.113.9"), true},
		{"older pass version", c("203.0.113.10", "203.0.113.10", "v0/203.0.113.10"), true},
	} {
		if got := platformTLSDue(tc.cl); got != tc.want {
			t.Errorf("%s: platformTLSDue = %t, want %t", tc.name, got, tc.want)
		}
	}
}
