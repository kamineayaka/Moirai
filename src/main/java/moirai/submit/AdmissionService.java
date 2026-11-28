package moirai.submit;

import moirai.k8s.ResourceFormula;
import moirai.loop.Demand;
import moirai.loop.FairShare;
import moirai.model.AdmitResult;
import moirai.model.Job;
import moirai.model.Observation;

public final class AdmissionService {

    public AdmitResult admit(AdmissionRequest request) {
        double qCpu = ResourceFormula.qCpu(
                request.quota().quotaCpu(), request.cluster().capacityCpu(), request.cpuOvercommit());
        long qMemory = ResourceFormula.qMemory(
                request.quota().quotaMemory(), request.cluster().capacityMemory());
        int limit = ResourceFormula.limitReplicas(qCpu, qMemory, request.podCpu(), request.podMemory());
        if (limit < 1) {
            return AdmitResult.queued(request.queuePositionIfRejected(), limit);
        }

        double tenantCpu = 0;
        long tenantMemory = 0;
        double clusterCpu = 0;
        long clusterMemory = 0;
        for (RunningShare job : request.running()) {
            double requestCpu = job.requestReplicas() * job.podCpu();
            long requestMemory = (long) job.requestReplicas() * job.podMemory();
            clusterCpu += requestCpu;
            clusterMemory += requestMemory;
            if (job.tenant().equals(request.tenant())) {
                tenantCpu += requestCpu;
                tenantMemory += requestMemory;
            }
        }
        if (tenantCpu + request.podCpu() > qCpu || tenantMemory + request.podMemory() > qMemory) {
            return AdmitResult.queued(request.queuePositionIfRejected(), limit);
        }
        double effectiveCpu = ResourceFormula.capacityCpuEffective(
                request.cluster().capacityCpu(), request.cpuOvercommit());
        if (clusterCpu + request.podCpu() > effectiveCpu
                || clusterMemory + request.podMemory() > request.cluster().capacityMemory()) {
            return AdmitResult.queued(request.queuePositionIfRejected(), limit);
        }
        if (!request.placement().requestFits()) {
            return AdmitResult.queued(request.queuePositionIfRejected(), limit);
        }

        int fair = fairShareReplicas(request, qCpu, qMemory, limit);
        int initial = request.placement().defaultScaleFits()
                ? Math.min(request.defaultReplicas(), Math.min(fair, limit))
                : Job.REQUEST_REPLICAS;
        if (initial < 1) {
            return AdmitResult.queued(request.queuePositionIfRejected(), limit);
        }
        return AdmitResult.accepted(initial, limit);
    }

    private static int fairShareReplicas(AdmissionRequest request, double qCpu, long qMemory, int limit) {
        double sumWeight = request.weight();
        double sumRequestCpu = Job.REQUEST_REPLICAS * request.podCpu();
        long sumRequestMemory = (long) Job.REQUEST_REPLICAS * request.podMemory();
        for (RunningShare job : request.running()) {
            if (!job.tenant().equals(request.tenant())) {
                continue;
            }
            sumRequestCpu += job.requestReplicas() * job.podCpu();
            sumRequestMemory += (long) job.requestReplicas() * job.podMemory();
            Observation observation = request.observations().get(job.id());
            if (Demand.needsMore(job.engine(), observation, request.flinkLagThreshold())) {
                sumWeight += job.weight();
            }
        }
        int cpuShare = FairShare.replicas(
                Job.REQUEST_REPLICAS,
                limit,
                request.weight(),
                sumWeight,
                qCpu - sumRequestCpu,
                request.podCpu());
        int memoryShare = FairShare.replicas(
                Job.REQUEST_REPLICAS,
                limit,
                request.weight(),
                sumWeight,
                (double) (qMemory - sumRequestMemory),
                (double) request.podMemory());
        return Math.min(cpuShare, memoryShare);
    }
}
