import axios, { AxiosRequestConfig } from 'axios'

import { RateLimitError } from '@crowd/types'

import { IProcessStreamContext } from '../../../types'
import {
  DISCOURSE_CREDENTIAL_HEADERS,
  DiscourseConnectionParams,
  DiscoursePostsByIdsInput,
  DiscoursePostsByIdsResponse,
} from '../types'

const serializeArrayToQueryString = (params: object) =>
  Object.entries(params)
    .map(([key, value]) => {
      if (Array.isArray(value)) {
        return value
          .map((val) => `${encodeURIComponent(key)}[]=${encodeURIComponent(val)}`)
          .join('&')
      }
      return `${encodeURIComponent(key)}=${encodeURIComponent(value)}`
    })
    .join('&')

// this methods returns ids of posts in a topic
// then we need to parse each topic individually (can be batched)
export const getDiscoursePostsByIds = async (
  params: DiscourseConnectionParams,
  input: DiscoursePostsByIdsInput,
  ctx: IProcessStreamContext,
): Promise<DiscoursePostsByIdsResponse> => {
  ctx.log.info({
    message: 'Fetching posts by ids from Discourse',
    forumHostName: params.forumHostname,
    input,
  })

  const queryParameters = {
    post_ids: input.post_ids,
  }

  const queryString = serializeArrayToQueryString(queryParameters)

  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const config: AxiosRequestConfig<any> = {
    method: 'get',
    url: `${params.forumHostname}/t/${input.topic_id}/posts.json?${queryString}`,
    headers: {
      'Api-Key': params.apiKey,
      'Api-Username': params.apiUsername,
    },
    redact: DISCOURSE_CREDENTIAL_HEADERS,
  }

  try {
    const response = await axios(config)
    return response.data
  } catch (err) {
    if (err.response && err.response.status === 429) {
      // wait 5 mins
      throw new RateLimitError(5 * 60, 'discourse/getpostsbyids')
    }
    ctx.log.error(
      { err, forumHostName: params.forumHostname, input },
      'Error while getting posts by ids from Discourse ',
    )
    throw err
  }
}
