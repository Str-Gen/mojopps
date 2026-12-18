// Test launcher for MAX 26.8 with JetPack 6. The regular PCI query on
// integrated GPUs returns NVML_ERROR_NOT_SUPPORTED. Only in that case,
// verify the single integrated CUDA device by UUID and use its driver
// attributes for the domain, bus and device fields read by MAX.
#define _GNU_SOURCE
#include <cuda.h>
#include <dlfcn.h>
#include <nvml.h>
#include <stdio.h>
#include <string.h>

static int same_device(const CUuuid *id, const char *uuid) {
    char expected[37];
    int j = 0;
    for (int i = 0; i < 16; ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10)
            expected[j++] = '-';
        snprintf(expected + j, 3, "%02x", (unsigned char)id->bytes[i]);
        j += 2;
    }
    return strcmp(expected, uuid) == 0;
}

nvmlReturn_t nvmlDeviceGetPciInfo_v3(nvmlDevice_t dev, nvmlPciInfo_t *info) {
    typedef nvmlReturn_t (*query)(nvmlDevice_t, nvmlPciInfo_t *);
    query lookup = (query)dlsym(RTLD_NEXT, "nvmlDeviceGetPciInfo_v3");
    if (!lookup)
        return NVML_ERROR_FUNCTION_NOT_FOUND;
    nvmlReturn_t rc = lookup(dev, info);
    if (rc != NVML_ERROR_NOT_SUPPORTED || !info)
        return rc;

    int count, integrated;
    CUdevice cu;
    CUuuid uid;
    char actual[NVML_DEVICE_UUID_BUFFER_SIZE] = {0};
    if (cuDeviceGetCount(&count) || count != 1 || cuDeviceGet(&cu, 0) ||
        cuDeviceGetAttribute(&integrated, CU_DEVICE_ATTRIBUTE_INTEGRATED, cu) ||
        !integrated || cuDeviceGetUuid(&uid, cu) ||
        nvmlDeviceGetUUID(dev, actual, sizeof(actual)) != NVML_SUCCESS ||
        !same_device(&uid, actual))
        return rc;

    int domain, bus, slot;
    if (cuDeviceGetAttribute(&domain, CU_DEVICE_ATTRIBUTE_PCI_DOMAIN_ID, cu) ||
        cuDeviceGetAttribute(&bus, CU_DEVICE_ATTRIBUTE_PCI_BUS_ID, cu) ||
        cuDeviceGetAttribute(&slot, CU_DEVICE_ATTRIBUTE_PCI_DEVICE_ID, cu))
        return rc;
    info->domain = domain;
    info->bus = bus;
    info->device = slot;
    fputs("MAX 26.8 test launcher matched the integrated GPU by UUID\n", stderr);
    return NVML_SUCCESS;
}
