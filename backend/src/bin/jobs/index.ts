import { CrowdJob } from '../../types/jobTypes'
import autoImportGroups from './autoImportGroupsioGroups'
import cleanUp from './cleanUp'
import integrationTicks from './integrationTicks'
import refreshGitlabToken from './refreshGitlabToken'
import refreshGroupsioToken from './refreshGroupsioToken'

const jobs: CrowdJob[] = [
  integrationTicks,
  cleanUp,
  refreshGroupsioToken,
  refreshGitlabToken,
  autoImportGroups,
]

export default jobs
