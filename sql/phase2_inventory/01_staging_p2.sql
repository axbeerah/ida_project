create schema if not exists staging;

create or replace table staging.stg_manufacturing as
with src as (
    select * from read_csv(
        {{p2_manufacturing_files}},
        header=true, union_by_name=true, all_varchar=true, nullstr=''
    )
)
select
    clean_id(ManufacturingOrderID) as ManufacturingOrderID,
    clean_id(ProductionBatchID) as ProductionBatchID,
    clean_id(MedicineID) as MedicineID,
    clean_txt(GTIN14) as GTIN14,
    clean_id(PlantID) as PlantID,
    try_cast(OrderDate as date) as OrderDate,
    clean_txt(DemandSignalSource) as DemandSignalSource,
    clean_txt(PlanningRunType) as PlanningRunType,
    clean_txt(ManufacturingPriority) as ManufacturingPriority,
    try_cast(PlannedStartDate as date) as PlannedStartDate,
    try_cast(PlannedCompletionDate as date) as PlannedCompletionDate,
    try_cast(ActualStartDate as date) as ActualStartDate,
    try_cast(ActualCompletionDate as date) as ActualCompletionDate,
    coalesce(try_cast(PlannedQuantityPacks as integer), 0) as PlannedQuantityPacks,
    coalesce(try_cast(ActualQuantityPacks as integer), 0) as ActualQuantityPacks,
    coalesce(try_cast(RejectedQuantityPacks as integer), 0) as RejectedQuantityPacks,
    coalesce(try_cast(ReleasedQuantityPacks as integer), 0) as ReleasedQuantityPacks,
    try_cast(YieldPct as decimal(8,2)) as YieldPct,
    clean_txt(BatchStatus) as BatchStatus,
    clean_txt(QualityTestStatus) as QualityTestStatus,
    try_cast(QualitySampleDate as date) as QualitySampleDate,
    try_cast(BatchReleaseDate as date) as BatchReleaseDate,
    try_cast(ExpiryDate as date) as ExpiryDate,
    coalesce(try_cast(StandardBatchSizePacks as integer), 0) as StandardBatchSizePacks,
    coalesce(try_cast(ManufacturingLeadTimeDays as integer), 0) as ManufacturingLeadTimeDays,
    try_cast(SetupHours as decimal(12,2)) as SetupHours,
    try_cast(RunHours as decimal(12,2)) as RunHours,
    try_cast(DowntimeHours as decimal(12,2)) as DowntimeHours,
    coalesce(try_cast(DelayDays as integer), 0) as DelayDays,
    clean_txt(DelayReason) as DelayReason,
    try_cast(LaborCostUSD as decimal(12,2)) as LaborCostUSD,
    try_cast(MaterialCostUSD as decimal(12,2)) as MaterialCostUSD,
    try_cast(OverheadCostUSD as decimal(12,2)) as OverheadCostUSD,
    try_cast(TotalManufacturingCostUSD as decimal(12,2)) as TotalManufacturingCostUSD,
    try_cast(CostPerReleasedPackUSD as decimal(12,4)) as CostPerReleasedPackUSD,
    yes_no(DeviationFlag) as DeviationFlag,
    clean_txt(DeviationCategory) as DeviationCategory,
    clean_txt(SourceSystem) as SourceSystem,
    try_cast(RecordCreatedTimestampUTC as timestamp) as RecordCreatedTimestampUTC
from src
qualify row_number() over (partition by clean_id(ManufacturingOrderID) order by try_cast(RecordCreatedTimestampUTC as timestamp) desc) = 1;

create or replace table staging.stg_manufacturer_delivery as
with src as (
    select * from read_csv(
        {{p2_delivery_files}},
        header=true, union_by_name=true, all_varchar=true, nullstr=''
    )
)
select
    clean_id(ShipmentID) as ShipmentID,
    coalesce(try_cast(ShipmentLineNumber as integer), 1) as LineNo,
    clean_txt(SSCC18) as SSCC18,
    clean_id(ManufacturingOrderID) as ManufacturingOrderID,
    clean_id(ProductionBatchID) as ProductionBatchID,
    clean_id(MedicineID) as MedicineID,
    clean_txt(GTIN14) as GTIN14,
    clean_id(OriginPlantID) as OriginPlantID,
    clean_txt(OriginPlantGLN) as OriginPlantGLN,
    clean_txt(OriginPlantName) as OriginPlantName,
    clean_id(DestinationWarehouseID) as DestinationWarehouseID,
    clean_txt(DestinationWarehouseGLN) as DestinationWarehouseGLN,
    clean_txt(DestinationWarehouseName) as DestinationWarehouseName,
    clean_txt(DestinationCity) as DestinationCity,
    clean_txt(DestinationState) as DestinationState,
    clean_id(DestinationCountryCode) as DestinationCountryCode,
    clean_id(CarrierID) as CarrierID,
    clean_txt(CarrierName) as CarrierName,
    clean_txt(TransportMode) as TransportMode,
    yes_no(ColdChainRequiredFlag) as ColdChainRequiredFlag,
    try_cast(DispatchDate as date) as DispatchDate,
    try_cast(PromisedDeliveryDate as date) as PromisedDeliveryDate,
    try_cast(ActualDeliveryDate as date) as ArrivalDate,
    clean_txt(ShipmentStatus) as ShipmentStatus,
    coalesce(try_cast(ShippedQuantityPacks as integer), 0) as ShippedPacks,
    coalesce(try_cast(ReceivedQuantityPacks as integer), 0) as ReceivedPacks,
    coalesce(try_cast(DamagedQuantityPacks as integer), 0) as DamagedPacks,
    coalesce(try_cast(ShortQuantityPacks as integer), 0) as ShortPacks,
    try_cast(DistanceMiles as decimal(12,2)) as DistanceMiles,
    try_cast(TransitHours as decimal(12,2)) as TransitHours,
    yes_no(OnTimeDeliveryFlag) as OnTimeDeliveryFlag,
    yes_no(InFullDeliveryFlag) as InFullDeliveryFlag,
    yes_no(OTIFFlag) as OTIFFlag,
    try_cast(FreightCostUSD as decimal(12,2)) as FreightCostUSD,
    try_cast(FreightCostPerPackUSD as decimal(12,4)) as FreightCostPerPackUSD,
    clean_txt(SealNumber) as SealNumber,
    yes_no(TemperatureMonitoringRequiredFlag) as TemperatureMonitoringRequiredFlag,
    yes_no(TemperatureExcursionFlag) as TemperatureExcursionFlag,
    yes_no(ProofOfDeliveryFlag) as ProofOfDeliveryFlag,
    clean_txt(DeliveryExceptionReason) as DeliveryExceptionReason,
    clean_txt(EPCISEventType) as EPCISEventType,
    clean_txt(SourceSystem) as SourceSystem
from src
qualify row_number() over (
    partition by clean_id(ShipmentID), coalesce(try_cast(ShipmentLineNumber as integer), 1)
    order by DispatchDate desc
) = 1;

create or replace table staging.stg_warehouse_snapshot as
with src as (
    select * from read_csv(
        {{p2_warehouse_files}},
        header=true, union_by_name=true, all_varchar=true, nullstr=''
    )
)
select
    clean_id(InventorySnapshotID) as InventorySnapshotID,
    try_cast(SnapshotDate as date) as SnapshotDate,
    clean_id(WarehouseLotID) as WarehouseLotID,
    clean_id(InboundShipmentID) as InboundShipmentID,
    coalesce(try_cast(InboundShipmentLineNumber as integer), 1) as InboundShipmentLineNumber,
    clean_id(ProductionBatchID) as ProductionBatchID,
    clean_id(MedicineID) as MedicineID,
    clean_txt(GTIN14) as GTIN14,
    clean_id(WarehouseID) as WarehouseID,
    clean_txt(WarehouseGLN) as WarehouseGLN,
    clean_txt(WarehouseName) as WarehouseName,
    clean_id(StorageZoneID) as StorageZoneID,
    clean_txt(StorageCondition) as StorageCondition,
    try_cast(BatchExpiryDate as date) as BatchExpiryDate,
    coalesce(try_cast(DaysToExpiry as integer), 0) as DaysToExpiry,
    clean_txt(InventoryStatus) as InventoryStatus,
    coalesce(try_cast(OpeningQuantityPacks as integer), 0) as OpeningQuantityPacks,
    coalesce(try_cast(ReceivedQuantityPacks as integer), 0) as ReceivedQuantityPacks,
    coalesce(try_cast(PutawayQuantityPacks as integer), 0) as PutawayQuantityPacks,
    coalesce(try_cast(QuarantineQuantityPacks as integer), 0) as QuarantineQuantityPacks,
    coalesce(try_cast(AvailableQuantityPacks as integer), 0) as AvailableQuantityPacks,
    coalesce(try_cast(ReservedQuantityPacks as integer), 0) as ReservedQuantityPacks,
    coalesce(try_cast(PickedQuantityPacks as integer), 0) as PickedQuantityPacks,
    coalesce(try_cast(ShippedQuantityPacks as integer), 0) as ShippedQuantityPacks,
    coalesce(try_cast(TransferInQuantityPacks as integer), 0) as TransferInQuantityPacks,
    coalesce(try_cast(TransferOutQuantityPacks as integer), 0) as TransferOutQuantityPacks,
    coalesce(try_cast(DamagedQuantityPacks as integer), 0) as DamagedQuantityPacks,
    coalesce(try_cast(ExpiredQuantityPacks as integer), 0) as ExpiredQuantityPacks,
    coalesce(try_cast(AdjustmentQuantityPacks as integer), 0) as AdjustmentQuantityPacks,
    coalesce(try_cast(ClosingQuantityPacks as integer), 0) as ClosingQuantityPacks,
    yes_no(StockoutFlag) as StockoutFlag,
    yes_no(NearExpiryFlag) as NearExpiryFlag,
    yes_no(FEFOComplianceFlag) as FEFOComplianceFlag,
    yes_no(CycleCountPerformedFlag) as CycleCountPerformedFlag,
    coalesce(try_cast(CycleCountVariancePacks as integer), 0) as CycleCountVariancePacks,
    try_cast(DockToStockHours as decimal(12,2)) as DockToStockHours,
    try_cast(OrderPickingAccuracyPct as decimal(8,2)) as OrderPickingAccuracyPct,
    coalesce(try_cast(AllocatedBinCapacityPacks as integer), 0) as AllocatedBinCapacityPacks,
    coalesce(try_cast(WarehouseTotalCapacityPacks as integer), 0) as WarehouseTotalCapacityPacks,
    clean_txt(WarehouseActivityStatus) as WarehouseActivityStatus,
    clean_txt(SourceSystem) as SourceSystem
from src
qualify row_number() over (partition by clean_id(InventorySnapshotID) order by try_cast(SnapshotDate as date) desc) = 1;
