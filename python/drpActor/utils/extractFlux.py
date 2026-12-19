import logging
import time

import numpy as np
import pandas as pd
from lsst.ip.isr import AssembleCcdTask
from pfs.datamodel import Identity

config = AssembleCcdTask.ConfigClass()
config.doTrim = True
assembleTask = AssembleCcdTask(config=config)

from pfs.drp.stella.extractSpectraTask import ExtractSpectraTask

config = ExtractSpectraTask.ConfigClass()
config.doCrosstalk = False
config.validate()
extractSpectra = ExtractSpectraTask(config=config)


def getWindowedFluxes(exp, dataId, fiberTrace, detectorMap, darkVariance=30, **kwargs):
    """Return an estimate of the median flux in each fibre

     Parameters
    ----------
    butler : `lsst.daf.butler.Butler`
        Butler instance for retrieving datasets.
    dataId : `dict`
        Dictionary specifying the exposure to process (e.g., exposure ID).
    fiberTrace : `FiberTrace`
        Fiber trace object containing fiber definitions and extraction profiles.
    detectorMap : `DetectorMap`
        Detector map object providing information about pixel-to-fiber mapping.
    darkVariance : `float`, optional
        Minimum variance value to be applied to prevent negative variance, by default 30.
    **kwargs : `dict`
        Additional overrides to update `dataId`.
    """
    start = time.time()
    dataId = dataId.copy()
    dataId.update(kwargs)

    md = exp.getMetadata()
    row0, row1 = md["W_CDROW0"], md["W_CDROWN"]

    maskVal = exp.mask.getPlaneBitMask(["SAT", "NO_DATA"])
    exp.mask.array[0:row0] = maskVal
    exp.mask.array[row1 + 1:] = maskVal
    exp.image.array[exp.mask.array != 0] = np.nan  # not 0; we're going to use np.nanmedian later

    for amp in exp.getDetector():
        exp[amp.getRawBBox()].image.array -= np.nanmedian(exp[amp.getRawHorizontalOverscanBBox()].image.array)

    exp = assembleTask.assembleCcd(exp)
    exp.variance = exp.image
    exp.variance.array += darkVariance  # need a floor to the noise to reduce the b arm

    spectra = extractSpectra.run(exp.maskedImage, fiberTrace, detectorMap).spectra.toPfsArm(dataId)
    spectra.flux[spectra.mask != 0] = np.nan

    df = pd.DataFrame(dict(flux=np.nanmedian(spectra.flux, axis=1), fiberId=spectra.fiberId))
    # calculating time.
    totalTime = round(time.time() - start, 1)
    logging.info(f'{dataId} flux extracted in {totalTime}s')
    return df


def applyQuickISR(exp, darkVariance=30):
    """Subtract each amplifier's overscan median and assemble the CCD.

    Parameters
    ----------
    exp : `lsst.afw.image.Exposure`
        Raw float exposure.
    darkVariance : `float`, optional
        Variance floor added to the image taken as variance.

    Returns
    -------
    exp : `lsst.afw.image.Exposure`
        Assembled exposure, its variance the image plus ``darkVariance``.
    """
    for amp in exp.getDetector():
        exp[amp.getRawBBox()].image.array -= np.nanmedian(exp[amp.getRawHorizontalOverscanBBox()].image.array)

    exp = assembleTask.assembleCcd(exp)
    exp.variance = exp.image
    exp.variance.array += darkVariance
    return exp


def extractSpectraFromExp(exp, dataId, fiberTrace, detectorMap, darkVariance=30):
    """Extract the spectra of a full-frame raw exposure, after a quick ISR.

    Parameters
    ----------
    exp : `lsst.afw.image.Exposure`
        Raw float exposure.
    dataId : `dict`
        visit, arm and spectrograph of the exposure; any other key is ignored.
    fiberTrace : `pfs.drp.stella.FiberTraceSet`
        Traces to extract.
    detectorMap : `pfs.drp.stella.DetectorMap`
        Detector map of the traces.
    darkVariance : `float`, optional
        Variance floor added after the ISR.

    Returns
    -------
    spectra : `pfs.datamodel.PfsArm`
        Extracted spectra, NaN where masked.
    """
    start = time.time()
    identity = Identity(visit=dataId['visit'], arm=dataId['arm'], spectrograph=dataId['spectrograph'])

    exp = applyQuickISR(exp, darkVariance=darkVariance)
    spectra = extractSpectra.run(exp.maskedImage, fiberTrace, detectorMap).spectra.toPfsArm(identity)
    spectra.flux[spectra.mask != 0] = np.nan

    logging.info(f'{identity} spectra extracted in {round(time.time() - start, 1)}s')
    return spectra


def getFluxRatio(exp, dataId, fiberTrace, detectorMap, refFlux, darkVariance=30):
    """Flux of each fibre of a full-frame raw exposure, and its ratio to a reference.

    Parameters
    ----------
    exp : `lsst.afw.image.Exposure`
        Raw float exposure.
    dataId : `dict`
        visit, arm and spectrograph of the exposure.
    fiberTrace : `pfs.drp.stella.FiberTraceSet`
        Traces to extract.
    detectorMap : `pfs.drp.stella.DetectorMap`
        Detector map of the traces.
    refFlux : `numpy.ndarray`
        Reference flux, shape (nFibers, nWavelength), in the fibre order of ``fiberTrace``.
    darkVariance : `float`, optional
        Variance floor added after the ISR.

    Returns
    -------
    df : `pandas.DataFrame`
        fiberId; flux, the median extracted flux; ratio, the median over wavelength of
        the flux divided by ``refFlux``.
    """
    spectra = extractSpectraFromExp(exp, dataId, fiberTrace, detectorMap, darkVariance=darkVariance)
    with np.errstate(invalid='ignore', divide='ignore'):
        ratio = np.nanmedian(spectra.flux / refFlux, axis=1)
    return pd.DataFrame(dict(fiberId=spectra.fiberId, flux=np.nanmedian(spectra.flux, axis=1), ratio=ratio))
