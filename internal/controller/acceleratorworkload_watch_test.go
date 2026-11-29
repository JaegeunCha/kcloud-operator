// ============================================================
// acceleratorworkload_watch_test.go: AcceleratorWorkload 컨트롤러 watch 등록 시험(매니저 기동)
// 상세: envtest 위에 이 컨트롤러만 등록한 매니저를 띄워, resource.k8s.io/v1 을 서빙하지 않는 REST
// mapper 에서도 기동·동기화하는지, NoMatch 가 아닌 mapper 오류는 SetupWithManager 가 돌려주는지,
// 서빙할 때는 소유한 ResourceClaimTemplate 변화가 재조정을 부르는지 본다.
// 생성일: 2026-11-29 | 수정일: 2026-11-29
// ============================================================
package controller

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	npuv1alpha1 "kcloud-operator/api/v1alpha1"
	"kcloud-operator/internal/intent"
)

// failGroupMapper 는 진짜 REST mapper 를 감싸 gv 를 찾는 RESTMapping(버전 목록에 gv.Version 이 있는 요청)만
// err 로 답하고 나머지(버전 없는 조회 포함)는 진짜 mapper 로 넘긴다 — 1.31~1.33 이 서빙하지 않는 것은
// resource.k8s.io/v1 이고, 1.33 에서 v1beta1·v1beta2 를 켜면 버전 없는 조회는 그 버전으로 답한다.
type failGroupMapper struct {
	meta.RESTMapper
	gv  schema.GroupVersion
	err error
}

func (m failGroupMapper) RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error) {
	if gk.Group != m.gv.Group || !slices.Contains(versions, m.gv.Version) {
		return m.RESTMapper.RESTMapping(gk, versions...)
	}
	return nil, m.err
}

// newAWManager 는 AcceleratorWorkload 컨트롤러를 등록한 매니저를 만든다. wrap 이 nil 이 아니면 매니저의
// REST mapper(캐시와 client 가 같이 쓰는 것)를 감싼다. CacheSyncTimeout 은 기본 2분 대신 5초다.
func newAWManager(wrap func(meta.RESTMapper) meta.RESTMapper) (ctrl.Manager, error) {
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme.Scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		// 스펙마다 매니저를 새로 만들므로 컨트롤러 이름 중복 검사를 끈다.
		Controller: config.Controller{SkipNameValidation: ptr.To(true), CacheSyncTimeout: 5 * time.Second},
		MapperProvider: func(c *rest.Config, hc *http.Client) (meta.RESTMapper, error) {
			m, err := apiutil.NewDynamicRESTMapper(c, hc)
			if err != nil || wrap == nil {
				return m, err
			}
			return wrap(m), nil
		},
	})
	Expect(err).NotTo(HaveOccurred())
	return mgr, (&AcceleratorWorkloadReconciler{
		Client: mgr.GetClient(), Scheme: mgr.GetScheme(),
		Recorder: mgr.GetEventRecorderFor("acceleratorworkload-controller"),
	}).SetupWithManager(mgr)
}

// startAWManager 는 매니저를 띄우고 스펙이 끝나면 멈춘다. 돌려주는 함수는 Eventually 안에서 부른다 —
// 매니저가 먼저 끝났으면 그 Start 오류(캐시 동기화 시간 초과 등)로 시한을 기다리지 않고 실패시킨다.
func startAWManager(mgr ctrl.Manager) (failIfExited func()) {
	mctx, stop := context.WithCancel(ctx)
	exited := make(chan struct{})
	var startErr error
	go func() {
		startErr = mgr.Start(mctx)
		close(exited)
	}()
	DeferCleanup(func() {
		stop()
		Eventually(exited).Should(BeClosed())
	})
	return func() {
		select {
		case <-exited:
			StopTrying("매니저가 먼저 끝남").Wrap(startErr).Now()
		default:
		}
	}
}

// createEnvAW 는 자기 이름과 같은 이름의 class 를 가리키는 워크로드를 만든다(class 는 만들지 않는다).
// startAWManager 보다 먼저 부른다 — DeferCleanup 은 역순이라 그래야 매니저가 멈춘 뒤에 객체를 지운다.
func createEnvAW(name string) *npuv1alpha1.AcceleratorWorkload {
	aw := awFixture()
	aw.Name, aw.UID, aw.Spec.Accelerator.Class = name, "", name
	Expect(k8sClient.Create(ctx, aw)).To(Succeed())
	DeferCleanup(func() {
		for _, obj := range []client.Object{
			aw,
			&npuv1alpha1.AcceleratorClass{ObjectMeta: metav1.ObjectMeta{Name: name}},
			&resourcev1.ResourceClaimTemplate{ObjectMeta: metav1.ObjectMeta{Name: draClaimTemplateName(name), Namespace: aw.Namespace}},
			&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: aw.Namespace}},
		} {
			_ = client.IgnoreNotFound(k8sClient.Delete(ctx, obj))
		}
	})
	return aw
}

// awRejectionReason 은 API 서버에서 다시 읽은 워크로드의 거절 사유다(거절이 아니면 빈 문자열).
func awRejectionReason(g Gomega, aw *npuv1alpha1.AcceleratorWorkload) string {
	var got npuv1alpha1.AcceleratorWorkload
	g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(aw), &got)).To(Succeed())
	if got.Status.Rejection == nil {
		return ""
	}
	return got.Status.Rejection.Reason
}

var _ = Describe("AcceleratorWorkload 컨트롤러 watch 등록", func() {
	// 진짜 mapper 는 그 group 의 첫 discovery 에 *apiutil.ErrResourceDiscoveryFailed, 이후 조회에
	// *meta.NoKindMatchError 로 답한다 — 어느 모양이든 미서빙으로 판정해야 한다.
	DescribeTable("resource.k8s.io/v1 을 서빙하지 않는 REST mapper 에서도 기동·동기화한다",
		func(name string, notServed error) {
			mgr, err := newAWManager(func(m meta.RESTMapper) meta.RESTMapper {
				return failGroupMapper{RESTMapper: m, gv: resourcev1.SchemeGroupVersion, err: notServed}
			})
			Expect(err).NotTo(HaveOccurred())
			aw := createEnvAW(name)
			failIfExited := startAWManager(mgr)

			// 재조정은 컨트롤러의 모든 watch 가 동기화된 뒤에야 돈다 — ClassNotFound 거절 기록이 그 증거다.
			Eventually(func(g Gomega) {
				failIfExited()
				g.Expect(awRejectionReason(g, aw)).To(Equal(npuv1alpha1.AWReasonClassNotFound))
			}).Should(Succeed())
		},
		Entry("첫 조회의 ErrResourceDiscoveryFailed", "aw-dra-unserved-first", &apiutil.ErrResourceDiscoveryFailed{
			resourcev1.SchemeGroupVersion: &meta.NoResourceMatchError{PartialResource: resourcev1.SchemeGroupVersion.WithResource("")},
		}),
		Entry("이후 조회의 NoKindMatchError", "aw-dra-unserved", &meta.NoKindMatchError{
			GroupKind:        resourcev1.SchemeGroupVersion.WithKind("ResourceClaimTemplate").GroupKind(),
			SearchedVersions: []string{resourcev1.SchemeGroupVersion.Version},
		}),
	)

	It("REST mapper 가 NoMatch 가 아닌 오류를 내면 SetupWithManager 가 그 오류를 돌려준다", func() {
		errDiscovery := errors.New("the server is currently unable to handle the request")
		_, err := newAWManager(func(m meta.RESTMapper) meta.RESTMapper {
			return failGroupMapper{RESTMapper: m, gv: resourcev1.SchemeGroupVersion, err: errDiscovery}
		})
		Expect(err).To(MatchError(errDiscovery))
	})

	It("resource.k8s.io/v1 을 서빙하면 소유한 ResourceClaimTemplate 변화가 재조정을 부른다", func() {
		mgr, err := newAWManager(nil)
		Expect(err).NotTo(HaveOccurred())
		aw := createEnvAW("aw-dra-served")
		failIfExited := startAWManager(mgr)

		Eventually(func(g Gomega) {
			failIfExited()
			g.Expect(awRejectionReason(g, aw)).To(Equal(npuv1alpha1.AWReasonClassNotFound))
		}).Should(Succeed())
		// 거절 기록(status 갱신)이 부른 재조정이 끝나기를 기다린다 — 그 재조정이 class 를 만든 뒤에
		// 돌면 아래 단언은 RCT watch 없이도 통과한다.
		time.Sleep(time.Second)

		// 이 컨트롤러는 AcceleratorClass 를 watch 하지 않는다. class 를 만든 뒤 소유 템플릿을 만들면 그
		// watch 만이 재조정을 불러 ClassNotFound 를 벗어난다(주기 재조정은 2분 뒤다).
		class := awClass()
		class.Name = aw.Spec.Accelerator.Class
		Expect(k8sClient.Create(ctx, class)).To(Succeed())
		// 템플릿 이벤트가 class 보다 먼저 닿으면 그 재조정은 캐시에서 다시 ClassNotFound 를 읽는다 — class 가
		// 매니저 캐시에 보인 뒤에 템플릿을 만든다.
		Eventually(func() error {
			return mgr.GetCache().Get(ctx, client.ObjectKeyFromObject(class), &npuv1alpha1.AcceleratorClass{})
		}).Should(Succeed())
		rct := renderResourceClaimTemplate(aw, &intent.Result{
			AllocationAPI: npuv1alpha1.AllocationAPIDRA, DeviceClassName: "gpu.example.com", Quantity: 1,
		})
		Expect(ctrl.SetControllerReference(aw, rct, scheme.Scheme)).To(Succeed())
		Expect(k8sClient.Create(ctx, rct)).To(Succeed())
		Eventually(func(g Gomega) {
			failIfExited()
			g.Expect(awRejectionReason(g, aw)).NotTo(Equal(npuv1alpha1.AWReasonClassNotFound))
		}).Should(Succeed())
	})
})
