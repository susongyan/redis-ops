export const nameRisk = 'DELETE_CHANGED_OR_RECREATED_V1'
export const nameWarning = '按 Key 名重新扫描并删除，可能删除扫描后被修改或同名重建的数据，即使内容相同。删除不可自动恢复。'
export const strictWarning = '当前没有可验证的业务版本或受控停写证明，仅可只读预检。切换模式需另建任务并重新授权。'
export const byName = task => task?.mode === 'KEY_NAME'
export const authorized = task => byName(task) && task.acceptedRisk === nameRisk && task.approvalStatus === 'APPROVED'
export function nameConsent(task) {
  if (!byName(task)) throw new Error(strictWarning)
  return { mode: task.mode, acceptedRisk: nameRisk }
}
