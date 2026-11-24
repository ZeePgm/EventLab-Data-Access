param([Parameter(Mandatory)][string]$Directory)
$ErrorActionPreference = 'Stop'
$directoryInfo = Get-Item -LiteralPath $Directory
$partition = Get-Partition -DriveLetter $directoryInfo.PSDrive.Name
$volume = $partition | Get-Volume
$disk = $partition | Get-Disk
$device = @(Get-PhysicalDisk | Where-Object {
    $_.DeviceId -eq $disk.Number -and $_.FriendlyName -eq $disk.FriendlyName
})
if ($device.Count -ne 1 -or $device[0].MediaType -ne 'SSD') { throw 'Physical SSD mapping unresolved' }
[ordered]@{
    queried = Get-Date -Format o
    root = $directoryInfo.FullName
    drive = $directoryInfo.PSDrive.Name
    volume_guid_path = $volume.Path
    filesystem = $volume.FileSystem
    partition = $partition.PartitionNumber
    disk_number = $disk.Number
    model = $disk.FriendlyName
    bus = $disk.BusType.ToString()
    media = $device[0].MediaType.ToString()
    logical_sector_bytes = $device[0].LogicalSectorSize
    physical_sector_bytes = $device[0].PhysicalSectorSize
} | ConvertTo-Json
