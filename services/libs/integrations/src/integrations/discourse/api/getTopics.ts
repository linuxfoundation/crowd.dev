import axios, { AxiosRequestConfig } from 'axios'

import { RateLimitError } from '@crowd/types'

import { IProcessStreamContext } from '../../../types'
import {
  DISCOURSE_CREDENTIAL_HEADERS,
  DiscourseConnectionParams,
  DiscourseTopicResponse,
  DiscourseTopicsInput,
} from '../types'

export const getDiscourseTopics = async (
  params: DiscourseConnectionParams,
  input: DiscourseTopicsInput,
  ctx: IProcessStreamContext,
): Promise<DiscourseTopicResponse> => {
  ctx.log.info({
    message: 'Fetching categories from Discourse',
    forumHostName: params.forumHostname,
  })

  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const config: AxiosRequestConfig<any> = {
    method: 'get',
    url: `${params.forumHostname}/c/${input.category_slug}/${input.category_id}.json`,
    headers: {
      'Api-Key': params.apiKey,
      'Api-Username': params.apiUsername,
    },
    redact: DISCOURSE_CREDENTIAL_HEADERS,
    params: {
      page: input.page,
    },
  }

  try {
    const response = await axios(config)
    return response.data
  } catch (err) {
    if (err.response && err.response.status === 429) {
      // wait 5 mins
      throw new RateLimitError(5 * 60, 'discourse/gettopics')
    }
    ctx.log.error(
      { err, forumHostName: params.forumHostname },
      'Error while getting Discourse categories',
    )
    throw err
  }
}
