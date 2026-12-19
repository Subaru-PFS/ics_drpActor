import os
from importlib import reload

import drpActor.utils.dotRoach as dotRoach
import drpActor.utils.drpParsing as drpParsing
import opscore.protocols.keys as keys
import opscore.protocols.types as types
from drpActor.utils.files import visitFiles

reload(dotRoach)


class DrpCmd(object):
    reduceTimeout = 300

    def __init__(self, actor):
        # This lets us access the rest of the actor.
        self.actor = actor
        self.butler = None

        # Declare the commands we implement. When the actor is started
        # these are registered with the parser, which will call the
        # associated methods when matched. The callbacks will be
        # passed a single argument, the parsed and typed command.
        #
        self.vocab = [
            ('ping', '', self.ping),
            ('status', '', self.status),

            ('ingest', '<visit> [<spectrograph>] [<arm>] [@(newEngine)]', self.ingest),
            ('reduce', '<where> [<skipRequireAdjustDetectorMap>] [<quickCDS>]', self.reduce),
            ('reduceGroup', '<sequenceId>', self.reduceGroup),
            ('catchUp', '[<lookback>]', self.catchUp),

            ('startDotRoach', '<dataRoot> <maskFile> <cams> [@(keepMoving)]', self.startDotRoach),
            ('stopDotRoach', '', self.stopDotRoach),
            ('processDotRoach', '<iteration>', self.processDotRoach),
            ('dotRoach', '@phase2', self.dotRoachPhase2),
            ('dotRoach', '@phase3', self.dotRoachPhase3),

            ('startFastRoach', '', self.startFastRoach),
            ('fastRoachFlux', '<visit>', self.fastRoachFlux),
            ('stopFastRoach', '', self.stopFastRoach),

        ]

        # Define typed command arguments for the above commands.
        self.keys = keys.KeysDictionary("drp_drp", (1, 1),
                                        keys.Key("rerun", types.String(), help="rerun drp folder"),
                                        keys.Key("filepath", types.String(), help="Raw FITS File path"),
                                        keys.Key("iteration", types.Int(), help="dotRoach iteration"),
                                        keys.Key("visit", types.String(),
                                                 help="visit argument, same parsing as 2d drp pipeline "
                                                      "eg visit=1..10 or visit=101^102"),
                                        keys.Key("spectrograph", types.String(),
                                                 help="optional spectrograph argument, same parsing as 2d drp pipeline "
                                                      "eg spectrograph=1^4"),
                                        keys.Key("arm", types.String(),
                                                 help="optional arm argument, same parsing as 2d drp pipeline "
                                                      "eg arm=b^r"),
                                        keys.Key("dataRoot", types.String(),
                                                 help="dataRoot which will contain the generated outputs"),
                                        keys.Key("maskFile", types.String(),
                                                 help="config file describing which cobras will be put behind dots."),
                                        keys.Key("cams", types.String() * (1,),
                                                 help='list of camera used for roaching.'),

                                        keys.Key("where", types.String(), help="where condition "
                                                                               "to select the dataset to reduce"),
                                        keys.Key("skipRequireAdjustDetectorMap", types.Bool('False', 'True'),
                                                 help="set reduceExposure.requireAdjustDetectorMap to the "
                                                      "opposite value, left untouched if not provided"),
                                        keys.Key("quickCDS", types.Bool('False', 'True'),
                                                 help="set isr.h4.quickCDS to that value, left untouched if "
                                                      "not provided"),
                                        keys.Key("sequenceId", types.Int(), help="iic_sequence_id"),
                                        keys.Key("lookback", types.Float(),
                                                 help="hours to look back, the configured value if not provided"),
                                        )

    @property
    def engine(self):
        return self.actor.engine

    def ping(self, cmd):
        """Query the actor for liveness/happiness."""
        cmd.finish("text='Present and (probably) well'")

    def status(self, cmd):
        """Report status and version; obtain and send current data"""
        self.actor.sendVersionKey(cmd)

        if self.engine is not None:
            cmd.inform(f'text="ingest queue={self.engine.ingestThread.queue.qsize()} '
                       f'reduce queue={self.engine.reduceThread.queue.qsize()}"')

        cmd.inform('text="Present!"')
        cmd.finish()

    def getEngine(self, cmdKeys):
        """Get drp engine."""
        engine = self.actor.engine if 'newEngine' not in cmdKeys else self.actor.loadDrpEngine()
        return engine

    def releaseEngine(self, engine, cmdKeys):
        """Stop an engine created for this command only, once the work queued on it is done."""
        if 'newEngine' in cmdKeys:
            engine.stop()

    def ingest(self, cmd):
        """Ingest visits into the configured datastore."""
        cmdKeys = cmd.cmd.keywords

        visits = cmdKeys["visit"].values[0]
        spectrograph = cmdKeys["spectrograph"].values[0] if 'spectrograph' in cmdKeys else None
        arms = cmdKeys["arm"].values[0] if 'arm' in cmdKeys else None

        engine = self.getEngine(cmdKeys)

        visitList = drpParsing.makeVisitList(visits)

        for visit in visitList:
            try:
                pfsConfigFile, exposureFiles = visitFiles(visit, spectrograph=spectrograph, arms=arms)
            except RuntimeError:
                cmd.warn(f'text="{visit} not found..."')
                continue

            engine.ingestThread.putMsg(engine.ingestFiles, pfsConfigFile=pfsConfigFile, exposureFiles=exposureFiles,
                                       cmd=cmd)

        # queued after the ingests, so finishing once they are done.
        engine.ingestThread.putMsg(cmd.finish)
        self.releaseEngine(engine, cmdKeys)

    def reduce(self, cmd):
        """Reduce the data selected by where."""
        cmdKeys = cmd.cmd.keywords

        # a plain str, opscore's String does not pickle into the reduction's child process.
        where = str(cmdKeys["where"].values[0])

        # Allow users to write string literals with double quotes inside the actor-quoted where:
        # where="'arm in (\"b\", \"r\")'"
        # Butler requires single-quoted strings, so convert "..." -> '...'.
        if '"' in where:
            where = where.replace('"', "'")

        # only the provided arguments are overridden, the others keep their current value.
        configOverride = dict()

        if 'skipRequireAdjustDetectorMap' in cmdKeys:
            skip = bool(cmdKeys['skipRequireAdjustDetectorMap'].values[0])
            configOverride['reduceExposure'] = {'requireAdjustDetectorMap': not skip}

        if 'quickCDS' in cmdKeys:
            configOverride['isr'] = {'h4.quickCDS': bool(cmdKeys['quickCDS'].values[0])}

        engine = self.getEngine(cmdKeys)
        engine.reduceThread.putMsg(engine.reduceCommand, cmd=cmd, where=where, configOverride=configOverride)
        self.releaseEngine(engine, cmdKeys)

    def reduceGroup(self, cmd):
        """Reduce the visits of an IIC sequence as one group, even if already reduced."""
        cmdKeys = cmd.cmd.keywords
        sequenceId = int(cmdKeys['sequenceId'].values[0])

        self.engine.ingestThread.putMsg(self.engine.reduceSequence, sequenceId=sequenceId, force=True, cmd=cmd)

    def catchUp(self, cmd):
        """Ingest and reduce the recent visits left behind."""
        cmdKeys = cmd.cmd.keywords
        lookback = float(cmdKeys['lookback'].values[0]) if 'lookback' in cmdKeys else None

        self.engine.ingestThread.putMsg(self.engine.catchUpVisits, lookback=lookback, cmd=cmd)

    def startDotRoach(self, cmd):
        """ Start dot loop. """
        cmdKeys = cmd.cmd.keywords
        # output root.
        dataRoot = cmdKeys['dataRoot'].values[0]
        # which fiber/cobra to put behind dot.
        maskFile = cmdKeys['maskFile'].values[0]
        # keep moving no matter what.
        keepMoving = 'keepMoving' in cmdKeys
        # which camera are used for roaching.
        cams = cmdKeys['cams'].values

        # lookup for any un-finalized roaching and finish it.
        if os.path.isdir(dataRoot):
            cmd.inform('text="found a DotRoach left-over, finishing it now..."')
            roach = dotRoach.DotRoach(self.engine, dataRoot, maskFile, "")
            roach.finish()

        self.engine.ingestThread.call(self.engine.startDotRoach, dataRoot=dataRoot, maskFile=maskFile, cams=cams,
                                      keepMoving=keepMoving)
        cmd.finish('text="starting loop... Run dotRoaches, run ! "')

    def processDotRoach(self, cmd):
        """ Data is actually processed on the fly, just basically generate status. """
        cmdKeys = cmd.cmd.keywords
        iteration = cmdKeys['iteration'].values[0]

        self.engine.dotRoach.waitForResult(iteration)
        self.engine.dotRoach.status(cmd)

        cmd.finish()

    def dotRoachPhase2(self, cmd):
        """ Data is actually processed on the fly, just basically generate status. """
        self.engine.dotRoach.phase2()
        cmd.finish()

    def dotRoachPhase3(self, cmd):
        """ Data is actually processed on the fly, just basically generate status. """
        self.engine.dotRoach.phase3()
        cmd.finish()

    def startFastRoach(self, cmd):
        """Stop reducing until stopFastRoach, and build the fastRoach calibration in the background."""
        self.engine.doAutoReduce = False
        cmd.finish('text="fastRoach: auto-reduce off, calibration queued"')
        self.engine.fastRoachThread.putMsg(self.engine.startFastRoach, cmd=self.actor.bcast)

    def fastRoachFlux(self, cmd):
        """Write the attenuation of every cobra in a trace to dot_roach_flux, once the calibration is built."""
        visit = int(cmd.cmd.keywords['visit'].values[0])
        self.engine.fastRoachThread.putMsg(self.engine.fastRoachFlux, visit=visit, cmd=cmd)

    def stopFastRoach(self, cmd):
        """Reduce again what is ingested from now on."""
        self.engine.doAutoReduce = True
        cmd.finish('text="fastRoach: auto-reduce on"')

    def stopDotRoach(self, cmd):
        """ Stop dot loop. """
        self.engine.ingestThread.call(self.engine.stopDotRoach, cmd=cmd)
        cmd.finish()

    def doReduce(self, cmd):
        """activating/deactivating auto reduction."""
        cmdKeys = cmd.cmd.keywords

        doReduce = 'off' not in cmdKeys
        self.engine.doAutoReduce = doReduce
        cmd.finish(f'text="do drp.autoReduce {doReduce}"')
