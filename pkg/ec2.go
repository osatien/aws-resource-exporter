package pkg

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/app-sre/aws-resource-exporter/pkg/awsclient"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2_types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/aws-sdk-go-v2/service/servicequotas"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	transitGatewayPerAccountQuotaCode string = "L-A2478D36"
	ec2ServiceCode                    string = "ec2"
)

var TransitGatewaysQuota *prometheus.Desc
var TransitGatewaysUsage *prometheus.Desc
var EC2InstanceNetworkBaselineBandwidth *prometheus.Desc
var EC2InstanceNetworkPeakBandwidth *prometheus.Desc

type EC2Exporter struct {
	configs []aws.Config
	cache   MetricsCache

	logger   *slog.Logger
	timeout  time.Duration
	interval time.Duration
}

func NewEC2Exporter(configs []aws.Config, logger *slog.Logger, config EC2Config, awsAccountId string) *EC2Exporter {

	logger.Info("Initializing EC2 exporter")
	constLabels := map[string]string{"aws_account_id": awsAccountId, QUOTA_CODE_KEY: transitGatewayPerAccountQuotaCode, SERVICE_CODE_KEY: ec2ServiceCode}

	TransitGatewaysQuota = prometheus.NewDesc(prometheus.BuildFQName(namespace, "", "ec2_transitgatewaysperregion_quota"), "Quota for maximum number of Transitgateways in this account", []string{"aws_region"}, constLabels)
	TransitGatewaysUsage = prometheus.NewDesc(prometheus.BuildFQName(namespace, "", "ec2_transitgatewaysperregion_usage"), "Number of Tranitgatewyas in the AWS Account", []string{"aws_region"}, constLabels)

	bandwidthConstLabels := map[string]string{"aws_account_id": awsAccountId}
	EC2InstanceNetworkBaselineBandwidth = prometheus.NewDesc(prometheus.BuildFQName(namespace, "", "ec2_instance_network_baseline_bandwidth_gbps"), "Baseline network bandwidth for an EC2 instance in Gbps", []string{"aws_region", "instance_id", "instance_type"}, bandwidthConstLabels)
	EC2InstanceNetworkPeakBandwidth = prometheus.NewDesc(prometheus.BuildFQName(namespace, "", "ec2_instance_network_peak_bandwidth_gbps"), "Peak network bandwidth for an EC2 instance in Gbps", []string{"aws_region", "instance_id", "instance_type"}, bandwidthConstLabels)

	return &EC2Exporter{
		configs: configs,
		cache:   *NewMetricsCache(*config.CacheTTL),

		logger:   logger,
		timeout:  *config.Timeout,
		interval: *config.Interval,
	}
}

func (e *EC2Exporter) Collect(ch chan<- prometheus.Metric) {
	for _, m := range e.cache.GetAllMetrics() {
		ch <- m
	}
}

func (e *EC2Exporter) CollectLoop() {
	for {
		ctx, ctxCancel := context.WithTimeout(context.Background(), e.timeout)
		defer ctxCancel()
		wg := &sync.WaitGroup{}
		wg.Add(len(e.configs))

		for _, cfg := range e.configs {
			go e.collectInRegion(cfg, e.logger, wg, ctx)
		}
		wg.Wait()

		e.logger.Info("EC2 metrics Updated")

		time.Sleep(e.interval)
	}
}

func (e *EC2Exporter) collectInRegion(cfg aws.Config, logger *slog.Logger, wg *sync.WaitGroup, ctx context.Context) {
	defer wg.Done()

	aws := awsclient.NewClientFromConfig(cfg)

	quota, err := getQuotaValueWithContext(aws, ec2ServiceCode, transitGatewayPerAccountQuotaCode, ctx)
	if err != nil {
		logger.Error("Could not retrieve Transit Gateway quota", slog.String("error", err.Error()))
		awsclient.AwsExporterMetrics.IncrementErrors()
		return
	}

	count, err := getTransitGatewaysCountWithContext(aws, ctx)
	if err != nil {
		logger.Error("Could not retrieve Transit Gateway count", slog.String("error", err.Error()))
		awsclient.AwsExporterMetrics.IncrementErrors()
		return
	}

	e.cache.AddMetric(prometheus.MustNewConstMetric(TransitGatewaysUsage, prometheus.GaugeValue, float64(count), cfg.Region))
	e.cache.AddMetric(prometheus.MustNewConstMetric(TransitGatewaysQuota, prometheus.GaugeValue, quota, cfg.Region))

	collectInstancesBandwidth(aws, cfg, &e.cache, logger, ctx)
}

func collectInstancesBandwidth(aws awsclient.Client, cfg aws.Config, cache *MetricsCache, logger *slog.Logger, ctx context.Context) {
	instances, err := aws.DescribeInstancesAll(ctx)
	if err != nil {
		logger.Error("Could not retrieve EC2 instances", slog.String("error", err.Error()))
		awsclient.AwsExporterMetrics.IncrementErrors()
		return
	}

	uniqueTypesMap := make(map[string]ec2_types.InstanceType)
	var runningInstances []ec2_types.Instance
	for _, inst := range instances {
		if inst.State != nil && inst.State.Name == ec2_types.InstanceStateNameRunning {
			runningInstances = append(runningInstances, inst)
			uniqueTypesMap[string(inst.InstanceType)] = inst.InstanceType
		}
	}

	var uniqueTypes []ec2_types.InstanceType
	for _, t := range uniqueTypesMap {
		uniqueTypes = append(uniqueTypes, t)
	}

	if len(uniqueTypes) == 0 {
		return
	}

	typeNetworkInfo := make(map[string]ec2_types.InstanceTypeInfo)

	// Chunk the API call by 100 instance types
	chunkSize := 100
	for i := 0; i < len(uniqueTypes); i += chunkSize {
		end := i + chunkSize
		if end > len(uniqueTypes) {
			end = len(uniqueTypes)
		}

		typesChunk := uniqueTypes[i:end]
		typesInfo, err := aws.DescribeInstanceTypes(ctx, typesChunk)
		if err != nil {
			logger.Error("Could not retrieve EC2 instance types info", slog.String("error", err.Error()))
			awsclient.AwsExporterMetrics.IncrementErrors()
			continue
		}

		for _, info := range typesInfo {
			typeNetworkInfo[string(info.InstanceType)] = info
		}
	}

	for _, inst := range runningInstances {
		info, ok := typeNetworkInfo[string(inst.InstanceType)]
		if !ok || info.NetworkInfo == nil || len(info.NetworkInfo.NetworkCards) == 0 {
			continue
		}

		card := info.NetworkInfo.NetworkCards[0]
		if card.BaselineBandwidthInGbps != nil {
			cache.AddMetric(prometheus.MustNewConstMetric(EC2InstanceNetworkBaselineBandwidth, prometheus.GaugeValue, *card.BaselineBandwidthInGbps, cfg.Region, *inst.InstanceId, string(inst.InstanceType)))
		}
		if card.PeakBandwidthInGbps != nil {
			cache.AddMetric(prometheus.MustNewConstMetric(EC2InstanceNetworkPeakBandwidth, prometheus.GaugeValue, *card.PeakBandwidthInGbps, cfg.Region, *inst.InstanceId, string(inst.InstanceType)))
		}
	}
}

func (e *EC2Exporter) Describe(ch chan<- *prometheus.Desc) {
	ch <- TransitGatewaysQuota
	ch <- TransitGatewaysUsage
	ch <- EC2InstanceNetworkBaselineBandwidth
	ch <- EC2InstanceNetworkPeakBandwidth
}

func getTransitGatewaysCountWithContext(client awsclient.Client, ctx context.Context) (int, error) {
	input := &ec2.DescribeTransitGatewaysInput{
		DryRun:     aws.Bool(false),
		MaxResults: aws.Int32(1000),
	}
	return client.GetTransitGatewaysCount(ctx, input)
}

func createGetServiceQuotaInput(serviceCode, quotaCode string) *servicequotas.GetServiceQuotaInput {
	return &servicequotas.GetServiceQuotaInput{
		ServiceCode: aws.String(serviceCode),
		QuotaCode:   aws.String(quotaCode),
	}
}

func getQuotaValueWithContext(client awsclient.Client, serviceCode string, quotaCode string, ctx context.Context) (float64, error) {
	sqOutput, err := client.GetServiceQuota(ctx, createGetServiceQuotaInput(serviceCode, quotaCode))

	if err != nil {
		return 0, err
	}

	if sqOutput.Quota == nil || sqOutput.Quota.Value == nil {
		return 0, fmt.Errorf("quota value not found for servicecode %s and quotacode %s", serviceCode, quotaCode)
	}

	return *sqOutput.Quota.Value, nil
}
