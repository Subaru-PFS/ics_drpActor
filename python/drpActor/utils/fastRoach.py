"""Attenuation of each cobra's fibre in a fastRoach landing trace, against a full-home trace.

The calibration (adjusted detectorMap, fiberTraces, reference spectra) is built from the
latest scienceTrace of a full home; each landing trace is extracted against it and
written to the opdb table dot_roach_flux, where fps reads it to size its push into the
black dots.
"""
import logging
import multiprocessing
import os
import signal
import tempfile
import time

import numpy as np
import pandas as pd
from drpActor.utils import catchUp
from drpActor.utils.extractFlux import applyQuickISR, extractSpectraFromExp, getFluxRatio
from ics.utils.database.opdb import OpDB
from ics.utils.opdb import opDB
from lsst.daf.butler import Butler
from pfs.datamodel import FiberStatus, PfsArm
from pfs.drp.stella.DetectorMapContinued import DetectorMap
from pfs.drp.stella.FiberTraceSetContinued import FiberTraceSet
from pfs.drp.stella.adjustDetectorMap import AdjustDetectorMapTask
from pfs.drp.stella.centroidTraces import CentroidTracesTask
from pfs.utils.fiberids import FiberIds

ARMS = ('b', 'r')
"""Arms extracted; the attenuation of a fibre is the mean of its arms."""

HOME_DESIGN = 'cobraHome'
"""Design name of a full home."""

REFERENCE_LOOKBACK_DAYS = 7
"""Days searched back for the reference trace."""

REFERENCE_CANDIDATES = 5
"""Latest full-home traces tried, in turn, as the reference."""

RAW_TIMEOUT = 60
"""Seconds to wait for the raw exposures of a landing trace to be ingested."""

CALIBRATION_TIMEOUT = 600
"""Seconds a camera's calibration process may take before it is terminated."""

EXTRACTION_TIMEOUT = 120
"""Seconds a camera's extraction process may take before it is terminated."""

MIN_MONITORS = 5
"""Fewest BROKENCOBRA fibres the lamp factor is taken from."""

MIN_LAMP_FACTOR = 0.05
"""Lamp factor below which a trace is taken to have no lamp."""

DOT_ROACH_FLUX = 'dot_roach_flux'

forked = multiprocessing.get_context('fork')


def referenceVisits(before=None, limit=REFERENCE_CANDIDATES):
    """The latest scienceTraces of a full home, latest first.

    A full home is the design `HOME_DESIGN`; a home restricted by a mask file has another
    design name.

    Parameters
    ----------
    before : `int`, optional
        Visit the trace must precede; any visit if None.
    limit : `int`
        Most visits returned.

    Returns
    -------
    visits : `list` of `int`
        Empty if no such trace was issued in the last `REFERENCE_LOOKBACK_DAYS` days.
    """
    sql = """
    SELECT sv.pfs_visit_id
    FROM sps_visit sv
    JOIN pfs_visit pv ON pv.pfs_visit_id = sv.pfs_visit_id
    JOIN visit_set vs ON vs.pfs_visit_id = sv.pfs_visit_id
    JOIN iic_sequence s ON s.iic_sequence_id = vs.iic_sequence_id
    JOIN pfs_config_sps cs ON cs.pfs_visit_id = sv.pfs_visit_id
    JOIN pfs_config c ON c.visit0 = cs.visit0
    JOIN pfs_design d ON d.pfs_design_id = c.pfs_design_id
    WHERE s.sequence_type = 'scienceTrace' AND sv.exp_type = 'flat' AND d.design_name = %(design)s
      AND pv.issued_at > now() - make_interval(days => %(days)s) AND sv.pfs_visit_id < %(before)s
    ORDER BY sv.pfs_visit_id DESC LIMIT %(limit)s
    """
    rows = opDB.fetchall(sql, dict(design=HOME_DESIGN, days=REFERENCE_LOOKBACK_DAYS,
                                   before=2 ** 31 - 1 if before is None else int(before), limit=int(limit)))
    return [int(row[0]) for row in rows]


def buildCameraCalibration(dataId, exposure, fiberProfiles, detectorMap, pfsConfig, outDir):
    """Adjust the detectorMap on a trace, make its fiberTraces and extract its spectra.

    Written to ``outDir`` as detectorMap_{arm}{spec}.fits,
    pfsFiberTrace-2000-01-01-000000-{arm}{spec}.fits and pfsArm_{arm}{spec}.fits.

    Parameters
    ----------
    dataId : `dict`
        visit, arm and spectrograph of the trace.
    exposure : `lsst.afw.image.Exposure`
        Raw exposure of the trace.
    fiberProfiles : `pfs.drp.stella.FiberProfileSet`
        Fibre profiles of the camera.
    detectorMap : `pfs.drp.stella.DetectorMap`
        Calibration detectorMap of the camera.
    pfsConfig : `pfs.datamodel.PfsConfig`
        pfsConfig of the trace.
    outDir : `str`
        Directory written to.
    """
    arm, spec = dataId['arm'], dataId['spectrograph']
    start = time.time()

    postIsrExp = applyQuickISR(exposure.convertF())
    lines = CentroidTracesTask().run(postIsrExp, detectorMap, pfsConfig=pfsConfig)
    detectorMap = AdjustDetectorMapTask().run(detectorMap, lines, arm, postIsrExp.visitInfo).detectorMap
    fiberTrace = fiberProfiles.makeFiberTracesFromDetectorMap(detectorMap)
    spectra = extractSpectraFromExp(exposure.convertF(), dataId, fiberTrace, detectorMap)

    detectorMap.writeFits(os.path.join(outDir, f'detectorMap_{arm}{spec}.fits'))
    fiberTrace.writeFits(os.path.join(outDir, f'pfsFiberTrace-2000-01-01-000000-{arm}{spec}.fits'))
    spectra.writeFits(os.path.join(outDir, f'pfsArm_{arm}{spec}.fits'))
    logging.info(f'fastRoach: {arm}{spec} calibrated in {round(time.time() - start, 1)}s')


def extractCameraRatio(exposure, dataId, fiberTrace, detectorMap, reference, results):
    """Append to ``results`` the flux ratio of one camera against its reference `PfsArm`, see `getFluxRatio`."""
    df = getFluxRatio(exposure.convertF(), dataId, fiberTrace, detectorMap, reference.flux)
    if not np.array_equal(df.fiberId.to_numpy(), reference.fiberId):
        raise ValueError(f'{dataId}: extracted fibres differ from the reference ones')
    results.append(df.assign(arm=dataId['arm'], spectrograph=dataId['spectrograph']))


def runInChild(target, args):
    """Run ``target(*args)`` with the default SIGTERM action, which the actor's own handler replaces."""
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    target(*args)


def runJobs(target, argsList, timeout, cmd, what):
    """Run ``target`` on each args in a forked process; the indices of those that did not exit cleanly.

    A process still running after ``timeout`` seconds from the start is terminated, then killed.
    """
    jobs = []
    for args in argsList:
        job = forked.Process(target=runInChild, args=(target, args))
        job.start()
        jobs.append(job)

    deadline = time.time() + timeout
    failed = []
    for i, job in enumerate(jobs):
        job.join(max(0., deadline - time.time()))
        if job.is_alive():
            job.terminate()
            job.join(5)
            if job.is_alive():
                job.kill()
                job.join()
            cmd.warn(f'text="fastRoach: {what[i]} terminated after {timeout}s"')
        if job.exitcode != 0:
            failed.append(i)
    return failed


class FastRoach:
    """Calibration from a full-home trace, and the attenuation of landing traces against it.

    Parameters
    ----------
    engine : `drpActor.utils.engine.DrpEngine`
        Source of the butlers and the opdb host.
    candidates : `list` of `int`
        Full-home traces the calibration may be built from, in order of preference,
        see `referenceVisits`.
    """
    fiberIds = FiberIds()

    def __init__(self, engine, candidates):
        self.engine = engine
        self.candidates = list(candidates)
        self.referenceVisit = None  # the candidate the calibration is built from
        self.calibrations = dict()  # (arm, spectrograph) -> (fiberTrace, detectorMap, reference PfsArm)
        self.monitorFiberIds = []
        self.error = None  # why the calibration could not be built
        self._butler = None
        self._db = None

    @property
    def butler(self):
        """A butler of this object's own, on the datastore's input and output collections."""
        if self._butler is None:
            self._butler = Butler(self.engine.datastore,
                                  collections=[self.engine.inputCollection, self.engine.outputCollection])
        return self._butler

    @property
    def db(self):
        if self._db is None:
            self._db = OpDB(host=opDB.host)
        return self._db

    @property
    def scratchDir(self):
        """Directory the calibration is staged in, next to the datastore."""
        scratch = os.path.join(os.path.dirname(os.path.normpath(self.engine.datastore)), 'fastRoachTmp')
        os.makedirs(scratch, exist_ok=True)
        return scratch

    def cameras(self, visit):
        """(arm, spectrograph) of the raw exposures of a visit ingested in the butler, in `ARMS`."""
        self.butler.registry.refresh()
        exposures = catchUp.ingestedExposures(self.butler, self.engine.rawRun, [visit]).get(visit, set())
        return sorted((arm, spec) for arm, spec in exposures if arm in ARMS)

    def exposedCameras(self, visit):
        """(arm, spectrograph) of the cameras opdb records an exposure of for a visit."""
        rows = self.db.fetchall('SELECT c.sps_camera_name FROM sps_exposure e '
                                'JOIN sps_camera c ON c.sps_camera_id = e.sps_camera_id '
                                'WHERE e.pfs_visit_id = %(visit)s', dict(visit=int(visit)))
        return {(name[0], int(name[1:])) for name, in rows}

    def dataId(self, visit, arm, spectrograph):
        return dict(instrument='PFS', visit=visit, arm=arm, spectrograph=spectrograph)

    def referenceExposures(self, visit):
        """The raw exposure of every ingested camera of a reference candidate.

        Raises
        ------
        RuntimeError
            The trace has no camera ingested, or is windowed.
        """
        cameras = self.cameras(visit)
        if not cameras:
            raise RuntimeError(f'no raw exposure of trace {visit} ingested')
        exposures = dict()
        for arm, spec in cameras:
            exposure = self.butler.get('raw.exposure', self.dataId(visit, arm, spec))
            if exposure.getMetadata().get('W_CDROW0', 0) > 0:
                raise RuntimeError(f'trace {visit} is windowed')
            exposures[arm, spec] = exposure
        return exposures

    def build(self, cmd):
        """Build the calibration of every camera of the first usable candidate, one process per camera.

        Raises
        ------
        RuntimeError
            No candidate is ingested and full frame, or no camera could be calibrated.
        """
        start = time.time()
        for visit in self.candidates:
            try:
                exposures = self.referenceExposures(visit)
            except RuntimeError as e:
                cmd.warn(f'text="fastRoach: reference candidate skipped: {e}"')
                continue
            self.referenceVisit = visit
            break
        else:
            raise RuntimeError(f'no usable reference among the traces {self.candidates}')

        cameras = sorted(exposures)
        butler = self.butler
        pfsConfig = butler.get('pfsConfig', self.dataId(self.referenceVisit, *cameras[0]))
        self.monitorFiberIds = list(pfsConfig.fiberId[pfsConfig.fiberStatus == FiberStatus.BROKENCOBRA])

        with tempfile.TemporaryDirectory(dir=self.scratchDir) as tmpDir:
            argsList = []
            for arm, spec in cameras:
                dataId = self.dataId(self.referenceVisit, arm, spec)
                argsList.append((dataId, exposures[arm, spec], butler.get('fiberProfiles', dataId),
                                 butler.get('detectorMap_calib', dataId), pfsConfig, tmpDir))

            runJobs(buildCameraCalibration, argsList, CALIBRATION_TIMEOUT, cmd,
                    [f'{arm}{spec} calibration' for arm, spec in cameras])

            for arm, spec in cameras:
                try:
                    detectorMap = DetectorMap.readFits(os.path.join(tmpDir, f'detectorMap_{arm}{spec}.fits'))
                    fiberTrace = FiberTraceSet.readFits(
                        os.path.join(tmpDir, f'pfsFiberTrace-2000-01-01-000000-{arm}{spec}.fits'))
                    reference = PfsArm.readFits(os.path.join(tmpDir, f'pfsArm_{arm}{spec}.fits'))
                except Exception as e:
                    cmd.warn(f'text="fastRoach: {arm}{spec} not calibrated: {str(e)[:120]}"')
                    continue
                self.calibrations[arm, spec] = fiberTrace, detectorMap, reference

        if not self.calibrations:
            raise RuntimeError(f'no camera of the reference trace {self.referenceVisit} calibrated')

        names = ','.join(f'{arm}{spec}' for arm, spec in sorted(self.calibrations))
        cmd.inform(f'text="fastRoach: calibration of {names} from visit {self.referenceVisit} '
                   f'built in {round(time.time() - start)}s"')

    def waitForCameras(self, visit, cmd, timeout=RAW_TIMEOUT):
        """The calibrated cameras of a visit, once all it exposed are ingested or ``timeout`` has passed.

        The cameras exposed are those opdb records for the visit, all the calibrated ones
        if it records none.
        """
        expected = set(self.calibrations) & self.exposedCameras(visit) or set(self.calibrations)
        start = time.time()
        while True:
            cameras = [cam for cam in self.cameras(visit) if cam in self.calibrations]
            if expected <= set(cameras) or time.time() - start > timeout:
                break
            time.sleep(1)

        missing = sorted(expected - set(cameras))
        if missing:
            cmd.warn(f'text="fastRoach: visit {visit} has no raw {",".join(a + str(s) for a, s in missing)} '
                     f'after {timeout}s"')
        return cameras

    def attenuation(self, visit, cmd):
        """Attenuation of every cobra's fibre in a trace, written to dot_roach_flux.

        flux_ratio is the fibre's flux over its reference flux, the mean of its arms;
        flux_ratio_norm divides it by the lamp factor, the median flux_ratio of the
        BROKENCOBRA fibres, which stay at home.

        Parameters
        ----------
        visit : `int`
            Trace visit.
        cmd : `Command`

        Returns
        -------
        fluxPerCobra : `pandas.DataFrame`
            The rows written: pfs_visit_id, cobra_id, flux_abs, flux_ratio, flux_ratio_norm.

        Raises
        ------
        RuntimeError
            No calibrated camera of the visit is ingested or extracted, or the trace has no
            lamp: a lamp factor below `MIN_LAMP_FACTOR`, or fewer than `MIN_MONITORS` fibres to take it from.
        """
        start = time.time()
        cameras = self.waitForCameras(visit, cmd)
        if not cameras:
            raise RuntimeError(f'no calibrated camera of visit {visit} ingested')

        with forked.Manager() as manager:
            results = manager.list()
            argsList = []
            for arm, spec in cameras:
                dataId = self.dataId(visit, arm, spec)
                fiberTrace, detectorMap, reference = self.calibrations[arm, spec]
                argsList.append((self.butler.get('raw.exposure', dataId), dataId, fiberTrace, detectorMap, reference,
                                 results))
            failed = runJobs(extractCameraRatio, argsList, EXTRACTION_TIMEOUT, cmd,
                             [f'{arm}{spec} extraction' for arm, spec in cameras])
            results = list(results)

        if failed:
            cmd.warn(f'text="fastRoach: visit {visit}: '
                     f'{",".join(a + str(s) for a, s in (cameras[i] for i in failed))} not extracted"')
        if not results:
            raise RuntimeError(f'no camera of visit {visit} extracted')

        perFiber = pd.concat(results).groupby('fiberId')[['flux', 'ratio']].mean().reset_index()
        monitors = perFiber[perFiber.fiberId.isin(self.monitorFiberIds)].ratio.dropna()
        lampFactor = float(monitors.median()) if len(monitors) else np.nan
        if len(monitors) < MIN_MONITORS or not lampFactor >= MIN_LAMP_FACTOR:
            raise RuntimeError(f'visit {visit}: lamp factor {lampFactor:.3f} from {len(monitors)} fibres; '
                               f'no lamp, or too few BROKENCOBRA fibres to tell')

        perFiber['cobra_id'] = self.fiberIds.fiberIdToCobraId(perFiber.fiberId.to_numpy())
        fluxPerCobra = perFiber[perFiber.cobra_id != FiberIds.MISSING_VALUE]
        fluxPerCobra = pd.DataFrame(dict(pfs_visit_id=visit,
                                         cobra_id=fluxPerCobra.cobra_id.astype(int).to_numpy(),
                                         flux_abs=fluxPerCobra.flux.to_numpy(),
                                         flux_ratio=fluxPerCobra.ratio.to_numpy(),
                                         flux_ratio_norm=fluxPerCobra.ratio.to_numpy() / lampFactor))

        self.db.insert_dataframe(df=fluxPerCobra, table=DOT_ROACH_FLUX)
        cmd.inform(f'text="fastRoach: visit {visit}: {len(fluxPerCobra)} cobras from {len(results)} cameras, '
                   f'lamp factor {lampFactor:.3f} from {len(monitors)} fibres, '
                   f'{round(time.time() - start, 1)}s"')
        return fluxPerCobra
